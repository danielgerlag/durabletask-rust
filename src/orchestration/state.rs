use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
    task::Waker,
    time::Duration,
};

use chrono::{DateTime, Utc};

use super::{Completion, EntitySignalOptions, RetryPolicy};
use crate::{
    EntityId, Error, ExecutionId, InstanceId, Result, TaskFailure, proto,
    types::{datetime, timestamp},
};
use proto::{
    orchestrator_action::OrchestratorActionType as Action,
    send_entity_message_action::EntityMessageType as EntityMessage,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct ActionId(pub i32);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct TaskId(u64);

#[derive(Clone, Debug, PartialEq)]
pub(super) enum RawOutcome {
    Success(Option<String>),
    Failure(TaskFailure),
    Canceled,
}

pub(super) enum TaskStatus {
    Pending,
    Ready(RawOutcome),
}

enum CancelKind {
    Timer(ActionId),
    External(String),
    Retry,
    Unsupported,
}

pub(super) struct TaskCell {
    pub status: TaskStatus,
    pub order: Option<u64>,
    pub waker: Option<Waker>,
    cancellation: CancelKind,
}

#[derive(Clone)]
pub(super) enum Operation {
    Activity(proto::ScheduleTaskAction),
    Child(proto::CreateSubOrchestrationAction),
}

#[derive(Clone)]
pub(super) enum Target {
    Task(TaskId),
    RetryAttempt(TaskId),
    RetryTimer(TaskId),
    Entity(TaskId, String),
    Lock(TaskId, String),
}

enum CommandStatus {
    New,
    Recorded,
    Completed(RawOutcome),
}

struct Command {
    action: proto::OrchestratorAction,
    status: CommandStatus,
    target: Option<Target>,
    suppressed: bool,
}

enum RetryStage {
    Attempt(ActionId),
    Backoff(ActionId),
}

struct RetryOperation {
    operation: Operation,
    policy: RetryPolicy,
    attempt: u32,
    started_at: DateTime<Utc>,
    stage: RetryStage,
}

struct BufferedEvent {
    event: proto::HistoryEvent,
    order: u64,
}

enum LockState {
    Free,
    Acquiring {
        id: String,
        entities: Vec<String>,
    },
    Held {
        id: String,
        available: BTreeMap<String, bool>,
    },
}

pub(super) struct State {
    pub instance_id: InstanceId,
    pub execution_id: Option<ExecutionId>,
    pub name: String,
    pub version: String,
    pub now: DateTime<Utc>,
    pub clock_initialized: bool,
    pub is_replaying: bool,
    pub open: bool,
    pub suspended: bool,
    pub terminal: bool,
    pub custom_status: Option<String>,
    pub tasks: BTreeMap<TaskId, Rc<RefCell<TaskCell>>>,
    pub order: u64,
    next_action: Option<i32>,
    next_task: u64,
    next_uuid: u64,
    commands: BTreeMap<ActionId, Command>,
    retries: BTreeMap<TaskId, RetryOperation>,
    waiters: BTreeMap<String, Vec<TaskId>>,
    buffered: BTreeMap<String, VecDeque<BufferedEvent>>,
    entity_requests: BTreeMap<String, ActionId>,
    locks: LockState,
    carryover: bool,
    terminal_action: Option<ActionId>,
}

impl State {
    pub fn new(request: &proto::OrchestratorRequest) -> Result<Self> {
        Ok(Self {
            instance_id: InstanceId::new(request.instance_id.clone())?,
            execution_id: request
                .execution_id
                .clone()
                .map(ExecutionId::new)
                .transpose()?,
            name: String::new(),
            version: String::new(),
            now: DateTime::UNIX_EPOCH,
            clock_initialized: false,
            is_replaying: false,
            open: true,
            suspended: false,
            terminal: false,
            custom_status: None,
            tasks: BTreeMap::new(),
            order: 0,
            next_action: Some(0),
            next_task: 0,
            next_uuid: 0,
            commands: BTreeMap::new(),
            retries: BTreeMap::new(),
            waiters: BTreeMap::new(),
            buffered: BTreeMap::new(),
            entity_requests: BTreeMap::new(),
            locks: LockState::Free,
            carryover: false,
            terminal_action: None,
        })
    }

    pub fn ensure_open(&self) -> Result<()> {
        if !self.open || self.terminal {
            Err(Error::Protocol(
                "durable operations are forbidden after replay closes".into(),
            ))
        } else {
            Ok(())
        }
    }

    pub fn ensure_no_locks(&self, operation: &str) -> Result<()> {
        if self.has_locks() {
            Err(Error::InvalidArgument(format!(
                "{operation} is not allowed inside an entity critical section"
            )))
        } else {
            Ok(())
        }
    }

    pub fn has_locks(&self) -> bool {
        !matches!(self.locks, LockState::Free)
    }

    fn allocate_action(&mut self) -> Result<ActionId> {
        let id = self
            .next_action
            .ok_or_else(|| Error::Protocol("action ID space exhausted".into()))?;
        self.next_action = id.checked_add(1);
        Ok(ActionId(id))
    }

    fn task(&mut self, cancellation: CancelKind) -> Result<TaskId> {
        let id = TaskId(self.next_task);
        self.next_task = self
            .next_task
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("task ID space exhausted".into()))?;
        self.tasks.insert(
            id,
            Rc::new(RefCell::new(TaskCell {
                status: TaskStatus::Pending,
                order: None,
                waker: None,
                cancellation,
            })),
        );
        Ok(id)
    }

    fn tick(&mut self) -> Result<u64> {
        self.order = self
            .order
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("completion order space exhausted".into()))?;
        Ok(self.order)
    }

    pub fn new_uuid(&mut self) -> Result<uuid::Uuid> {
        self.ensure_open()?;
        let counter = self.next_uuid;
        self.next_uuid = counter
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("deterministic UUID counter exhausted".into()))?;
        let timestamp = format!(
            "{}.{:07}Z",
            self.now.format("%Y-%m-%dT%H:%M:%S"),
            self.now.timestamp_subsec_nanos() / 100,
        );
        let name = format!("{}_{}_{}", self.instance_id, timestamp, counter);
        let namespace = uuid::Uuid::from_u128(0x9e952958_5e33_4daf_827f_2fa12937b875);
        Ok(uuid::Uuid::new_v5(&namespace, name.as_bytes()))
    }

    pub fn set_clock(&mut self, value: Option<prost_types::Timestamp>) -> Result<()> {
        let value = datetime(
            value.ok_or_else(|| Error::Protocol("orchestrator-start timestamp missing".into()))?,
        )?;
        if self.clock_initialized && value < self.now {
            return Err(Error::Protocol(
                "orchestrator-start timestamps moved backwards".into(),
            ));
        }
        self.now = value;
        self.clock_initialized = true;
        Ok(())
    }

    pub fn command(&mut self, action: Action, target: Option<Target>) -> Result<ActionId> {
        self.ensure_open()?;
        let id = self.allocate_action()?;
        self.insert_command(id, action, target);
        Ok(id)
    }

    fn insert_command(&mut self, id: ActionId, action: Action, target: Option<Target>) {
        self.commands.insert(
            id,
            Command {
                action: proto::OrchestratorAction {
                    id: id.0,
                    orchestrator_action_type: Some(action),
                },
                status: CommandStatus::New,
                target,
                suppressed: false,
            },
        );
    }

    fn operation(&mut self, operation: &Operation, target: Target) -> Result<ActionId> {
        self.ensure_open()?;
        let id = self.allocate_action()?;
        let action = match operation {
            Operation::Activity(value) => Action::ScheduleTask(value.clone()),
            Operation::Child(value) => {
                let mut value = value.clone();
                if value.instance_id.is_empty() {
                    value.instance_id = format!("{}:{:04x}", self.instance_id, id.0);
                }
                Action::CreateSubOrchestration(value)
            }
        };
        self.insert_command(id, action, Some(target));
        Ok(id)
    }

    pub fn schedule(
        &mut self,
        operation: Operation,
        policy: Option<RetryPolicy>,
    ) -> Result<TaskId> {
        self.ensure_open()?;
        if matches!(operation, Operation::Child(_)) {
            self.ensure_no_locks("sub-orchestration")?;
        }
        if let Some(policy) = policy {
            policy.validate()?;
            let task = self.task(CancelKind::Retry)?;
            let action = self.operation(&operation, Target::RetryAttempt(task))?;
            self.retries.insert(
                task,
                RetryOperation {
                    operation,
                    policy,
                    attempt: 1,
                    started_at: self.now,
                    stage: RetryStage::Attempt(action),
                },
            );
            Ok(task)
        } else {
            let task = self.task(CancelKind::Unsupported)?;
            self.operation(&operation, Target::Task(task))?;
            Ok(task)
        }
    }

    pub fn timer(&mut self, deadline: DateTime<Utc>) -> Result<TaskId> {
        self.ensure_open()?;
        validate_deadline(deadline)?;
        let id = self.allocate_action()?;
        let task = self.task(CancelKind::Timer(id))?;
        self.insert_command(
            id,
            Action::CreateTimer(proto::CreateTimerAction {
                fire_at: Some(timestamp(deadline)),
            }),
            Some(Target::Task(task)),
        );
        Ok(task)
    }

    pub fn wait_for_event(&mut self, name: &str) -> Result<TaskId> {
        self.ensure_open()?;
        let key = name.to_uppercase();
        let task = self.task(CancelKind::External(key.clone()))?;
        if let Some(buffered) = self.buffered.get_mut(&key).and_then(VecDeque::pop_front) {
            let Some(proto::history_event::EventType::EventRaised(event)) =
                buffered.event.event_type
            else {
                return Err(Error::Protocol("invalid buffered external event".into()));
            };
            self.complete_task_at(task, RawOutcome::Success(event.input), buffered.order)?;
        } else {
            self.waiters.entry(key).or_default().push(task);
        }
        Ok(task)
    }

    pub fn external_event(&mut self, event: &proto::HistoryEvent) -> Result<()> {
        let Some(proto::history_event::EventType::EventRaised(raised)) = &event.event_type else {
            return Err(Error::Protocol("expected an external event".into()));
        };
        let key = raised.name.to_uppercase();
        if !self.terminal
            && let Some(task) = self.waiters.get_mut(&key).and_then(Vec::pop)
        {
            return self.complete_task(task, RawOutcome::Success(raised.input.clone()));
        }
        let order = self.tick()?;
        self.buffered
            .entry(key)
            .or_default()
            .push_back(BufferedEvent {
                event: event.clone(),
                order,
            });
        Ok(())
    }

    fn complete_task(&mut self, task: TaskId, outcome: RawOutcome) -> Result<()> {
        let order = self.tick()?;
        self.complete_task_at(task, outcome, order)
    }

    fn complete_task_at(&mut self, task: TaskId, outcome: RawOutcome, order: u64) -> Result<()> {
        let cell = self
            .tasks
            .get(&task)
            .ok_or_else(|| Error::Protocol("unknown local task".into()))?;
        let mut cell = cell.borrow_mut();
        if matches!(cell.status, TaskStatus::Pending) {
            cell.status = TaskStatus::Ready(outcome);
            cell.order = Some(order);
            if let Some(waker) = cell.waker.take() {
                waker.wake();
            }
        }
        Ok(())
    }

    pub fn cancel(&mut self, task: TaskId) -> Result<()> {
        self.ensure_open()?;
        {
            let cell = self.tasks[&task].borrow();
            if matches!(cell.status, TaskStatus::Ready(_)) {
                return Ok(());
            }
            match &cell.cancellation {
                CancelKind::Timer(id) => {
                    self.commands
                        .get_mut(id)
                        .expect("timer owns an action")
                        .suppressed = true;
                }
                CancelKind::External(key) => {
                    if let Some(waiters) = self.waiters.get_mut(key) {
                        waiters.retain(|id| *id != task);
                    }
                }
                CancelKind::Retry => {
                    if let Some(retry) = self.retries.remove(&task)
                        && let RetryStage::Backoff(id) = retry.stage
                    {
                        self.commands
                            .get_mut(&id)
                            .expect("retry owns a timer")
                            .suppressed = true;
                    }
                }
                CancelKind::Unsupported => {
                    return Err(Error::Unsupported(
                        "this operation cannot be canceled; its durable side effect remains scheduled"
                            .into(),
                    ));
                }
            }
        }
        self.complete_task(task, RawOutcome::Canceled)
    }

    pub fn record(
        &mut self,
        id: i32,
        kind: &str,
        matches: impl FnOnce(&Action) -> bool,
    ) -> Result<()> {
        let command = self.commands.get_mut(&ActionId(id)).ok_or_else(|| {
            Error::NonDeterminism(format!(
                "history {kind} action {id} has no matching scheduled command"
            ))
        })?;
        if !command
            .action
            .orchestrator_action_type
            .as_ref()
            .is_some_and(matches)
        {
            return Err(Error::NonDeterminism(format!(
                "history {kind} action {id} changed its kind, name, version, input, or options"
            )));
        }
        if !matches!(command.status, CommandStatus::New) {
            return Err(Error::Protocol(format!(
                "duplicate schedule marker for action {id}"
            )));
        }
        command.status = CommandStatus::Recorded;
        Ok(())
    }

    pub fn complete_action(
        &mut self,
        id: i32,
        outcome: RawOutcome,
        kind: &str,
        matches: impl FnOnce(&Action) -> bool,
    ) -> Result<()> {
        let command = self.commands.get_mut(&ActionId(id)).ok_or_else(|| {
            Error::NonDeterminism(format!("history {kind} refers to unknown action {id}"))
        })?;
        if !command
            .action
            .orchestrator_action_type
            .as_ref()
            .is_some_and(matches)
        {
            return Err(Error::NonDeterminism(format!(
                "history {kind} does not match the kind or deadline of action {id}"
            )));
        }
        match &command.status {
            CommandStatus::New => {
                return Err(Error::Protocol(format!(
                    "action {id} completed before its schedule marker"
                )));
            }
            CommandStatus::Completed(previous) => {
                return if previous == &outcome {
                    Ok(())
                } else {
                    Err(Error::Protocol(format!(
                        "action {id} has conflicting completion events"
                    )))
                };
            }
            CommandStatus::Recorded => {}
        }
        command.status = CommandStatus::Completed(outcome.clone());
        let target = command.target.clone();
        match target {
            Some(Target::Task(task)) => self.complete_task(task, outcome),
            Some(Target::RetryAttempt(task)) => self.retry_attempt(task, ActionId(id), outcome),
            Some(Target::RetryTimer(task)) => self.retry_timer(task, ActionId(id)),
            Some(Target::Entity(task, entity)) => {
                if let LockState::Held { available, .. } = &mut self.locks
                    && let Some(available) = available.get_mut(&entity)
                {
                    *available = true;
                }
                self.complete_task(task, outcome)
            }
            Some(Target::Lock(task, section)) => {
                let LockState::Acquiring { id, entities } = &self.locks else {
                    return Err(Error::Protocol(
                        "entity lock grant without acquisition".into(),
                    ));
                };
                if id != &section {
                    return Err(Error::Protocol(
                        "entity lock grant changed section ID".into(),
                    ));
                }
                self.locks = LockState::Held {
                    id: section,
                    available: entities
                        .iter()
                        .map(|entity| (entity.clone(), true))
                        .collect(),
                };
                self.complete_task(task, outcome)
            }
            None => Err(Error::Protocol(format!(
                "action {id} has no completion target"
            ))),
        }
    }

    fn retry_attempt(&mut self, task: TaskId, action: ActionId, outcome: RawOutcome) -> Result<()> {
        let Some(mut retry) = self.retries.remove(&task) else {
            return Ok(()); // Explicit cancellation keeps committed attempts in history.
        };
        if !matches!(retry.stage, RetryStage::Attempt(id) if id == action) {
            return Err(Error::Protocol("retry completed the wrong attempt".into()));
        }
        let delay = match &outcome {
            RawOutcome::Failure(failure) if !self.terminal => retry.delay(self.now, failure)?,
            _ => None,
        };
        if let Some(delay) = delay {
            let deadline = self
                .now
                .checked_add_signed(
                    chrono::Duration::from_std(delay)
                        .map_err(|_| Error::InvalidArgument("retry delay is too large".into()))?,
                )
                .ok_or_else(|| Error::InvalidArgument("retry deadline is out of range".into()))?;
            validate_deadline(deadline)?;
            let action = self.command(
                Action::CreateTimer(proto::CreateTimerAction {
                    fire_at: Some(timestamp(deadline)),
                }),
                Some(Target::RetryTimer(task)),
            )?;
            retry.stage = RetryStage::Backoff(action);
            self.retries.insert(task, retry);
            Ok(())
        } else {
            self.complete_task(task, outcome)
        }
    }

    fn retry_timer(&mut self, task: TaskId, action: ActionId) -> Result<()> {
        let Some(mut retry) = self.retries.remove(&task) else {
            return Ok(());
        };
        if !matches!(retry.stage, RetryStage::Backoff(id) if id == action) {
            return Err(Error::Protocol("retry fired the wrong timer".into()));
        }
        if self.terminal {
            return Ok(());
        }
        retry.attempt = retry
            .attempt
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("retry attempt counter exhausted".into()))?;
        let action = self.operation(&retry.operation, Target::RetryAttempt(task))?;
        retry.stage = RetryStage::Attempt(action);
        self.retries.insert(task, retry);
        Ok(())
    }

    pub fn call_entity(
        &mut self,
        entity: &EntityId,
        operation: &str,
        input: Option<String>,
    ) -> Result<TaskId> {
        self.ensure_open()?;
        let entity = entity.to_string();
        match &mut self.locks {
            LockState::Acquiring { .. } => {
                return Err(Error::InvalidArgument(
                    "entity locks are not yet granted".into(),
                ));
            }
            LockState::Held { available, .. } => {
                let available = available.get_mut(&entity).ok_or_else(|| {
                    Error::InvalidArgument("entity is outside the current lock set".into())
                })?;
                if !*available {
                    return Err(Error::InvalidArgument(
                        "a locked entity already has an outstanding call".into(),
                    ));
                }
                *available = false;
            }
            LockState::Free => {}
        }
        let request_id = self.new_uuid()?.to_string();
        let task = self.task(CancelKind::Unsupported)?;
        let action = self.command(
            entity_action(EntityMessage::EntityOperationCalled(
                proto::EntityOperationCalledEvent {
                    request_id: request_id.clone(),
                    operation: operation.to_owned(),
                    scheduled_time: None,
                    input,
                    parent_instance_id: Some(self.instance_id.as_str().to_owned()),
                    parent_execution_id: self
                        .execution_id
                        .as_ref()
                        .map(|id| id.as_str().to_owned()),
                    target_instance_id: Some(entity.clone()),
                },
            )),
            Some(Target::Entity(task, entity)),
        )?;
        self.entity_requests.insert(request_id, action);
        Ok(task)
    }

    pub fn signal_entity(
        &mut self,
        entity: &EntityId,
        operation: &str,
        input: Option<String>,
        options: EntitySignalOptions,
    ) -> Result<()> {
        self.ensure_open()?;
        let entity = entity.to_string();
        match &self.locks {
            LockState::Held { available, .. } if available.contains_key(&entity) => {
                return Err(Error::InvalidArgument(
                    "signals to a locked entity are not allowed".into(),
                ));
            }
            LockState::Acquiring { .. } => {
                return Err(Error::InvalidArgument(
                    "entity locks are not yet granted".into(),
                ));
            }
            _ => {}
        }
        if let Some(deadline) = options.scheduled_time {
            validate_deadline(deadline)?;
        }
        let request_id = self.new_uuid()?.to_string();
        self.command(
            entity_action(EntityMessage::EntityOperationSignaled(
                proto::EntityOperationSignaledEvent {
                    request_id,
                    operation: operation.to_owned(),
                    scheduled_time: options.scheduled_time.map(timestamp),
                    input,
                    target_instance_id: Some(entity),
                },
            )),
            None,
        )?;
        Ok(())
    }

    pub fn lock_entities(&mut self, entities: &[EntityId]) -> Result<(TaskId, String)> {
        self.ensure_open()?;
        self.ensure_no_locks("nested lock acquisition")?;
        let mut entities: Vec<_> = entities.iter().map(ToString::to_string).collect();
        entities.sort_by(|left, right| left.encode_utf16().cmp(right.encode_utf16()));
        entities.dedup();
        if entities.is_empty() {
            return Err(Error::InvalidArgument("entity lock set is empty".into()));
        }
        let id = self.new_uuid()?.to_string();
        let task = self.task(CancelKind::Unsupported)?;
        let action = self.command(
            entity_action(EntityMessage::EntityLockRequested(
                proto::EntityLockRequestedEvent {
                    critical_section_id: id.clone(),
                    lock_set: entities.clone(),
                    position: 0,
                    parent_instance_id: Some(self.instance_id.as_str().to_owned()),
                },
            )),
            Some(Target::Lock(task, id.clone())),
        )?;
        self.entity_requests.insert(id.clone(), action);
        self.locks = LockState::Acquiring {
            id: id.clone(),
            entities,
        };
        Ok((task, id))
    }

    pub fn release_locks(&mut self, section: &str) -> Result<()> {
        match &self.locks {
            LockState::Free => return Ok(()),
            LockState::Acquiring { .. } => {
                return Err(Error::InvalidArgument(
                    "entity locks are not yet granted".into(),
                ));
            }
            LockState::Held { id, .. } if id != section => {
                return Err(Error::InvalidArgument("entity lock handle is stale".into()));
            }
            LockState::Held { available, .. } if available.values().any(|value| !value) => {
                return Err(Error::InvalidArgument(
                    "cannot release entity locks with outstanding calls".into(),
                ));
            }
            _ => {}
        }
        let LockState::Held { id, available } = &self.locks else {
            unreachable!("lock state was checked");
        };
        let id = id.clone();
        let entities: Vec<_> = available.keys().cloned().collect();
        for entity in entities {
            self.command(
                entity_action(EntityMessage::EntityUnlockSent(
                    proto::EntityUnlockSentEvent {
                        critical_section_id: id.clone(),
                        parent_instance_id: Some(self.instance_id.as_str().to_owned()),
                        target_instance_id: Some(entity),
                    },
                )),
                None,
            )?;
        }
        self.locks = LockState::Free;
        Ok(())
    }

    pub fn complete_entity(
        &mut self,
        request_id: &str,
        outcome: RawOutcome,
        is_lock: bool,
    ) -> Result<()> {
        let action = self.entity_requests.get(request_id).ok_or_else(|| {
            Error::NonDeterminism(format!("unknown entity response ID {request_id}"))
        })?;
        self.complete_action(action.0, outcome, "entity response", |action| {
            matches!(
                action,
                Action::SendEntityMessage(proto::SendEntityMessageAction {
                    entity_message_type: Some(EntityMessage::EntityLockRequested(_))
                }) if is_lock
            ) || matches!(
                action,
                Action::SendEntityMessage(proto::SendEntityMessageAction {
                    entity_message_type: Some(EntityMessage::EntityOperationCalled(_))
                }) if !is_lock
            )
        })
    }

    pub fn finish(&mut self, outcome: Result<Completion<Option<String>>>) -> Result<()> {
        let (status, result, failure, version) = match outcome {
            Ok(Completion::Complete(output)) => {
                (proto::OrchestrationStatus::Completed, output, None, None)
            }
            Ok(Completion::ContinueAsNew(request)) => {
                self.ensure_no_locks("continue-as-new")?;
                self.carryover = request.options.keep_unprocessed_events;
                (
                    proto::OrchestrationStatus::ContinuedAsNew,
                    request.input,
                    None,
                    request.options.new_version,
                )
            }
            Err(error) => match error {
                Error::Protocol(_)
                | Error::NonDeterminism(_)
                | Error::Unsupported(_)
                | Error::Transport(_)
                | Error::Rpc(_)
                | Error::Worker(_)
                | Error::Authentication(_) => return Err(error),
                Error::Canceled => (proto::OrchestrationStatus::Canceled, None, None, None),
                error => (
                    proto::OrchestrationStatus::Failed,
                    None,
                    Some(TaskFailure::from(error).into_proto()),
                    None,
                ),
            },
        };
        if let LockState::Held { id, .. } = &self.locks {
            let id = id.clone();
            self.release_locks(&id)?;
        } else if matches!(self.locks, LockState::Acquiring { .. }) {
            return Err(Error::Unsupported(
                "workflow completed while an entity lock request was still outstanding".into(),
            ));
        }
        self.set_terminal(status, result, failure, version)
    }

    fn set_terminal(
        &mut self,
        status: proto::OrchestrationStatus,
        result: Option<String>,
        failure_details: Option<proto::TaskFailureDetails>,
        new_version: Option<String>,
    ) -> Result<()> {
        let id = if let Some(id) = self.terminal_action {
            id
        } else {
            self.allocate_action()?
        };
        self.insert_command(
            id,
            Action::CompleteOrchestration(proto::CompleteOrchestrationAction {
                orchestration_status: status as i32,
                result,
                failure_details,
                new_version,
                ..Default::default()
            }),
            None,
        );
        self.terminal_action = Some(id);
        self.terminal = true;
        Ok(())
    }

    pub fn terminate(&mut self, input: Option<String>) -> Result<()> {
        self.suspended = false;
        self.carryover = false;
        // The service owns termination cleanup. Never unlock from replay Drop.
        self.set_terminal(proto::OrchestrationStatus::Terminated, input, None, None)
    }

    pub fn actions(&self) -> Vec<proto::OrchestratorAction> {
        if self.suspended {
            return Vec::new();
        }
        let mut carryover: Vec<_> = self.buffered.values().flatten().collect();
        carryover.sort_by_key(|event| event.order);
        self.commands
            .values()
            .filter(|command| matches!(command.status, CommandStatus::New) && !command.suppressed)
            .map(|command| {
                let mut action = command.action.clone();
                if self.carryover
                    && let Some(Action::CompleteOrchestration(completed)) =
                        &mut action.orchestrator_action_type
                    && completed.orchestration_status
                        == proto::OrchestrationStatus::ContinuedAsNew as i32
                {
                    completed.carryover_events =
                        carryover.iter().map(|event| event.event.clone()).collect();
                }
                action
            })
            .collect()
    }
}

impl RetryOperation {
    fn delay(&self, now: DateTime<Utc>, failure: &TaskFailure) -> Result<Option<Duration>> {
        if self.attempt >= self.policy.max_attempts || failure.non_retriable {
            return Ok(None);
        }
        let cap = self.policy.max_retry_interval.unwrap_or(
            chrono::Duration::MAX
                .to_std()
                .map_err(|_| Error::Protocol("invalid maximum retry duration".into()))?,
        );
        let mut factor = self.policy.backoff_coefficient;
        let mut exponent = self.attempt - 1;
        let mut multiplier = 1.0;
        // Integer exponentiation avoids platform libm differences in replayed
        // timer deadlines for fractional backoff coefficients.
        while exponent != 0 {
            if exponent & 1 != 0 {
                multiplier *= factor;
            }
            exponent >>= 1;
            factor *= factor;
        }
        let seconds =
            (self.policy.first_retry_interval.as_secs_f64() * multiplier).min(cap.as_secs_f64());
        let delay = Duration::try_from_secs_f64(seconds)
            .map_err(|_| Error::InvalidArgument("retry backoff is out of range".into()))?;
        if let Some(timeout) = self.policy.retry_timeout {
            let elapsed = (now - self.started_at).to_std().unwrap_or_default();
            if elapsed
                .checked_add(delay)
                .is_none_or(|total| total > timeout)
            {
                return Ok(None);
            }
        }
        Ok(Some(delay))
    }
}

fn entity_action(message: EntityMessage) -> Action {
    Action::SendEntityMessage(proto::SendEntityMessageAction {
        entity_message_type: Some(message),
    })
}

fn validate_deadline(deadline: DateTime<Utc>) -> Result<()> {
    if !(1..=9999).contains(&chrono::Datelike::year(&deadline)) {
        return Err(Error::InvalidArgument(
            "timer deadline must be within protobuf years 1 through 9999".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_ids_are_checked_and_never_wrap() {
        let mut state = State::new(&proto::OrchestratorRequest {
            instance_id: "instance".into(),
            ..Default::default()
        })
        .unwrap();
        state.next_action = Some(i32::MAX);
        assert_eq!(state.allocate_action().unwrap(), ActionId(i32::MAX));
        assert!(matches!(state.allocate_action(), Err(Error::Protocol(_))));
        assert!(matches!(state.allocate_action(), Err(Error::Protocol(_))));
    }

    #[test]
    fn deterministic_uuid_counter_is_checked_and_never_wraps() {
        let mut state = State::new(&proto::OrchestratorRequest {
            instance_id: "instance".into(),
            ..Default::default()
        })
        .unwrap();
        state.next_uuid = u64::MAX;
        assert!(matches!(state.new_uuid(), Err(Error::Protocol(_))));
    }
}
