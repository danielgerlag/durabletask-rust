use std::{
    cell::RefCell,
    collections::VecDeque,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use futures::{
    future::LocalBoxFuture,
    task::{ArcWake, waker_ref},
};

use super::{
    Completion, OrchestrationContext, OrchestrationFactory,
    state::{RawOutcome, State, TaskStatus},
};
use crate::{Error, ExecutionId, Result, TaskFailure, proto};
use proto::{
    history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    send_entity_message_action::EntityMessageType as EntityMessage,
};

struct WakeFlag(AtomicBool);

impl ArcWake for WakeFlag {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.store(true, Ordering::Release);
    }
}

struct Execution {
    state: Rc<RefCell<State>>,
    future: Option<LocalBoxFuture<'static, Result<Completion<Option<String>>>>>,
    wake: Arc<WakeFlag>,
    started: bool,
}

impl Drop for Execution {
    fn drop(&mut self) {
        self.state.borrow_mut().open = false;
        self.future.take();
    }
}

impl Execution {
    fn drain(&mut self) -> Result<()> {
        let waker = waker_ref(&self.wake);
        let mut cx = Context::from_waker(&waker);
        let mut polls = 0;
        while self.wake.0.swap(false, Ordering::AcqRel) {
            if self.state.borrow().suspended || self.state.borrow().terminal {
                break;
            }
            let Some(future) = self.future.as_mut() else {
                break;
            };
            polls += 1;
            if polls > 100_000 {
                return Err(Error::Unsupported(
                    "workflow did not become durably blocked; only await durable operations".into(),
                ));
            }
            if let Poll::Ready(outcome) = future.as_mut().poll(&mut cx) {
                self.state.borrow_mut().finish(outcome)?;
                self.future.take();
                break;
            }
        }
        Ok(())
    }

    fn process(
        &mut self,
        event: &proto::HistoryEvent,
        factory: &OrchestrationFactory,
    ) -> Result<()> {
        let kind = event
            .event_type
            .as_ref()
            .ok_or_else(|| Error::Protocol("history event has no recognized event type".into()))?;
        match kind {
            Event::OrchestratorStarted(_) => {
                self.state.borrow_mut().set_clock(event.timestamp)?;
            }
            Event::ExecutionStarted(started) => {
                if self.started {
                    return Err(Error::Protocol("duplicate ExecutionStarted event".into()));
                }
                {
                    let mut state = self.state.borrow_mut();
                    if !state.clock_initialized {
                        state.set_clock(event.timestamp)?;
                    }
                    if let Some(instance) = &started.orchestration_instance {
                        if instance.instance_id != state.instance_id.as_str() {
                            return Err(Error::Protocol(
                                "ExecutionStarted instance ID differs from request".into(),
                            ));
                        }
                        if let Some(execution_id) = &instance.execution_id {
                            if state
                                .execution_id
                                .as_ref()
                                .is_some_and(|id| id.as_str() != execution_id)
                            {
                                return Err(Error::Protocol(
                                    "ExecutionStarted execution ID differs from request".into(),
                                ));
                            }
                            state.execution_id = Some(ExecutionId::new(execution_id.clone())?);
                        }
                    }
                    state.name = started.name.clone();
                    state.version = started.version.clone().unwrap_or_default();
                }
                self.started = true;
                self.future = Some(factory(
                    OrchestrationContext {
                        state: self.state.clone(),
                    },
                    started.input.clone(),
                ));
                self.wake.0.store(true, Ordering::Release);
            }
            Event::TaskScheduled(scheduled) => {
                self.state
                    .borrow_mut()
                    .record(event.event_id, "activity", |action| {
                        matches!(action, Action::ScheduleTask(a)
                        if a.name == scheduled.name
                            && version(&a.version) == version(&scheduled.version)
                            && a.input == scheduled.input)
                    })?;
            }
            Event::TaskCompleted(completed) => {
                self.state.borrow_mut().complete_action(
                    completed.task_scheduled_id,
                    RawOutcome::Success(completed.result.clone()),
                    "activity completion",
                    |action| matches!(action, Action::ScheduleTask(_)),
                )?;
            }
            Event::TaskFailed(failed) => {
                self.state.borrow_mut().complete_action(
                    failed.task_scheduled_id,
                    failure(&failed.failure_details)?,
                    "activity failure",
                    |action| matches!(action, Action::ScheduleTask(_)),
                )?;
            }
            Event::SubOrchestrationInstanceCreated(created) => {
                self.state
                    .borrow_mut()
                    .record(event.event_id, "child", |action| {
                        matches!(action, Action::CreateSubOrchestration(a)
                        if a.name == created.name
                            && version(&a.version) == version(&created.version)
                            && a.input == created.input
                            && a.instance_id == created.instance_id)
                    })?;
            }
            Event::SubOrchestrationInstanceCompleted(completed) => {
                self.state.borrow_mut().complete_action(
                    completed.task_scheduled_id,
                    RawOutcome::Success(completed.result.clone()),
                    "child completion",
                    |action| matches!(action, Action::CreateSubOrchestration(_)),
                )?;
            }
            Event::SubOrchestrationInstanceFailed(failed) => {
                self.state.borrow_mut().complete_action(
                    failed.task_scheduled_id,
                    failure(&failed.failure_details)?,
                    "child failure",
                    |action| matches!(action, Action::CreateSubOrchestration(_)),
                )?;
            }
            Event::TimerCreated(created) => {
                self.state.borrow_mut().record(event.event_id, "timer", |action| {
                    matches!(action, Action::CreateTimer(a) if a.fire_at == created.fire_at)
                })?;
            }
            Event::TimerFired(fired) => {
                self.state.borrow_mut().complete_action(
                    fired.timer_id,
                    RawOutcome::Success(None),
                    "timer firing",
                    |action| matches!(action, Action::CreateTimer(a) if a.fire_at == fired.fire_at),
                )?;
            }
            Event::EventRaised(_) => self.state.borrow_mut().external_event(event)?,
            Event::EventSent(sent) => {
                self.state.borrow_mut().record(event.event_id, "sent event", |action| {
                    matches!(action, Action::SendEvent(a)
                        if a.instance.as_ref().is_some_and(|instance| instance.instance_id == sent.instance_id)
                            && a.name == sent.name && a.data == sent.input)
                })?;
            }
            Event::ExecutionSuspended(_) => self.state.borrow_mut().suspended = true,
            Event::ExecutionResumed(_) => self.state.borrow_mut().suspended = false,
            Event::ExecutionTerminated(terminated) => {
                self.state
                    .borrow_mut()
                    .terminate(terminated.input.clone())?;
                self.future.take();
            }
            Event::EntityOperationCalled(called) => {
                self.state.borrow_mut().record(event.event_id, "entity call", |action| {
                    matches!(entity_message(action), Some(EntityMessage::EntityOperationCalled(a))
                        if a.request_id == called.request_id
                            && a.operation == called.operation
                            && a.input == called.input
                            && a.scheduled_time == called.scheduled_time
                            && a.target_instance_id == called.target_instance_id)
                })?;
            }
            Event::EntityOperationSignaled(signaled) => {
                self.state.borrow_mut().record(event.event_id, "entity signal", |action| {
                    matches!(entity_message(action), Some(EntityMessage::EntityOperationSignaled(a))
                        if a.request_id == signaled.request_id
                            && a.operation == signaled.operation
                            && a.input == signaled.input
                            && a.scheduled_time == signaled.scheduled_time
                            && a.target_instance_id == signaled.target_instance_id)
                })?;
            }
            Event::EntityOperationCompleted(completed) => {
                self.state.borrow_mut().complete_entity(
                    &completed.request_id,
                    RawOutcome::Success(completed.output.clone()),
                    false,
                )?;
            }
            Event::EntityOperationFailed(failed) => {
                self.state.borrow_mut().complete_entity(
                    &failed.request_id,
                    failure(&failed.failure_details)?,
                    false,
                )?;
            }
            Event::EntityLockRequested(requested) => {
                self.state
                    .borrow_mut()
                    .record(event.event_id, "entity lock", |action| {
                        matches!(entity_message(action), Some(EntityMessage::EntityLockRequested(a))
                        if a.critical_section_id == requested.critical_section_id
                            && a.lock_set == requested.lock_set
                            && a.position == requested.position)
                    })?;
            }
            Event::EntityLockGranted(granted) => {
                self.state.borrow_mut().complete_entity(
                    &granted.critical_section_id,
                    RawOutcome::Success(None),
                    true,
                )?;
            }
            Event::EntityUnlockSent(unlocked) => {
                self.state
                    .borrow_mut()
                    .record(event.event_id, "entity unlock", |action| {
                        matches!(entity_message(action), Some(EntityMessage::EntityUnlockSent(a))
                        if a.critical_section_id == unlocked.critical_section_id
                            && a.target_instance_id == unlocked.target_instance_id)
                    })?;
            }
            Event::ExecutionCompleted(completed) => {
                self.state.borrow_mut().record(
                    event.event_id,
                    "workflow completion",
                    |action| {
                        matches!(action, Action::CompleteOrchestration(a)
                        if a.orchestration_status == completed.orchestration_status
                            && a.result == completed.result
                            && a.failure_details == completed.failure_details)
                    },
                )?;
            }
            // These two records delimit service turns; neither represents work.
            Event::OrchestratorCompleted(_) | Event::GenericEvent(_) => {}
            Event::HistoryState(_) => {
                return Err(Error::Unsupported(
                    "HistoryState replay is not supported".into(),
                ));
            }
            Event::ContinueAsNew(_) => {
                return Err(Error::Unsupported(
                    "legacy ContinueAsNew history is not supported".into(),
                ));
            }
            Event::ExecutionRewound(_) => {
                return Err(Error::Unsupported(
                    "ExecutionRewound replay is not supported".into(),
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn replay(
    request: &proto::OrchestratorRequest,
    factory: &OrchestrationFactory,
) -> Result<proto::OrchestratorResponse> {
    if request.requires_history_streaming {
        return Err(Error::Unsupported(
            "history must be materialized before deterministic replay".into(),
        ));
    }
    let mut execution = Execution {
        state: Rc::new(RefCell::new(State::new(request)?)),
        future: None,
        wake: Arc::new(WakeFlag(AtomicBool::new(false))),
        started: false,
    };
    let mut events: VecDeque<_> = request
        .past_events
        .iter()
        .map(|event| (event, true))
        .chain(request.new_events.iter().map(|event| (event, false)))
        .collect();
    let mut suspended_events = VecDeque::new();
    while let Some((event, is_replaying)) = events.pop_front() {
        let kind = event
            .event_type
            .as_ref()
            .ok_or_else(|| Error::Protocol("history event has no recognized event type".into()))?;
        if matches!(
            kind,
            Event::HistoryState(_) | Event::ContinueAsNew(_) | Event::ExecutionRewound(_)
        ) {
            return Err(Error::Unsupported(format!(
                "history event {} cannot be replayed by this runtime",
                event.event_id
            )));
        }
        if execution.state.borrow().suspended {
            match kind {
                Event::ExecutionResumed(_) | Event::ExecutionTerminated(_) => {}
                Event::ExecutionSuspended(_) => continue,
                _ => {
                    suspended_events.push_back((event, is_replaying));
                    continue;
                }
            }
        }
        execution.state.borrow_mut().is_replaying = is_replaying;
        execution.process(event, factory)?;
        if matches!(kind, Event::ExecutionResumed(_)) {
            suspended_events.append(&mut events);
            events = std::mem::take(&mut suspended_events);
        } else if matches!(kind, Event::ExecutionTerminated(_)) {
            suspended_events.clear();
        }
        execution.drain()?;
    }
    if !execution.started {
        return Err(Error::Protocol(
            "orchestration history has no ExecutionStarted event".into(),
        ));
    }
    let state = execution.state.borrow();
    if !state.terminal
        && !state.suspended
        && !state.tasks.values().any(|task| {
            let task = task.borrow();
            matches!(task.status, TaskStatus::Pending) && task.waker.is_some()
        })
    {
        return Err(Error::NonDeterminism(
            "workflow is pending without a durable wait; only await durable operations".into(),
        ));
    }
    Ok(proto::OrchestratorResponse {
        instance_id: request.instance_id.clone(),
        actions: state.actions(),
        custom_status: state.custom_status.clone(),
        orchestration_trace_context: request.orchestration_trace_context.clone(),
        ..Default::default()
    })
}

fn version(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or_default()
}

fn failure(details: &Option<proto::TaskFailureDetails>) -> Result<RawOutcome> {
    let details = details
        .clone()
        .ok_or_else(|| Error::Protocol("task failure is missing failure details".into()))?;
    Ok(RawOutcome::Failure(TaskFailure::from_proto(details)?))
}

fn entity_message(action: &Action) -> Option<&EntityMessage> {
    match action {
        Action::SendEntityMessage(message) => message.entity_message_type.as_ref(),
        _ => None,
    }
}
