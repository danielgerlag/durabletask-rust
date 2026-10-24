//! Async workflows that resume by replaying saved history.
//!
//! Schedule work with this context and await [`DurableTask`]s. Do not use network
//! I/O, the system clock, random numbers, Tokio timers, `tokio::spawn`, or
//! `tokio::select!` inside a workflow. [`OrchestrationContext::race`] selects the
//! first completion recorded in history, not the first future polled.
//!
//! Scheduling records a command before the task is awaited. Dropping the task
//! does not cancel it. Timers and event waits can be canceled explicitly.
//! Discarding futures after replay does not cancel work or release entity locks.

mod replay;
mod state;
mod task;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use futures::future::LocalBoxFuture;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    ActivityRef, EntityId, Error, ExecutionId, InstanceId, OrchestrationRef, Result, TaskKey, proto,
};
use state::{Operation, State};

pub(crate) use replay::replay;
pub use task::{DurableTask, RaceResult};

pub(crate) type OrchestrationFactory = Arc<
    dyn Fn(
            OrchestrationContext,
            Option<String>,
        ) -> LocalBoxFuture<'static, Result<Completion<Option<String>>>>
        + Send
        + Sync,
>;

pub type WorkflowResult<O> = Result<Completion<O>>;

#[derive(Debug)]
pub enum Completion<O> {
    Complete(O),
    ContinueAsNew(ContinueRequest),
}

/// Serialized input and options for the next execution.
#[derive(Clone, Debug)]
pub struct ContinueRequest {
    pub input: Option<String>,
    pub options: ContinueOptions,
}

#[derive(Clone, Debug, Default)]
pub struct ContinueOptions {
    /// Keep unprocessed events, including those later in the current work item.
    pub keep_unprocessed_events: bool,
    /// `Some("")` explicitly selects an unversioned orchestration.
    pub new_version: Option<String>,
}

/// Durable retries. `max_attempts` includes the first attempt.
#[derive(Clone, Debug)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub first_retry_interval: Duration,
    pub backoff_coefficient: f64,
    pub max_retry_interval: Option<Duration>,
    pub retry_timeout: Option<Duration>,
}

impl RetryPolicy {
    pub fn new(max_attempts: u32, first_retry_interval: Duration) -> Result<Self> {
        let policy = Self {
            max_attempts,
            first_retry_interval,
            backoff_coefficient: 1.0,
            max_retry_interval: None,
            retry_timeout: None,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_attempts == 0
            || self.first_retry_interval.is_zero()
            || !self.backoff_coefficient.is_finite()
            || self.backoff_coefficient < 1.0
            || self.max_retry_interval.is_some_and(|d| d.is_zero())
            || self.retry_timeout.is_some_and(|d| d.is_zero())
        {
            return Err(Error::InvalidArgument(
                "retry attempts and intervals must be positive; backoff must be finite and >= 1"
                    .into(),
            ));
        }
        chrono::Duration::from_std(self.first_retry_interval)
            .map_err(|_| Error::InvalidArgument("retry interval is too large".into()))?;
        for interval in [self.max_retry_interval, self.retry_timeout]
            .into_iter()
            .flatten()
        {
            chrono::Duration::from_std(interval)
                .map_err(|_| Error::InvalidArgument("retry interval is too large".into()))?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct ActivityOptions {
    pub retry_policy: Option<RetryPolicy>,
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default)]
pub struct ChildOptions {
    pub instance_id: Option<InstanceId>,
    pub retry_policy: Option<RetryPolicy>,
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default)]
pub struct EntitySignalOptions {
    pub scheduled_time: Option<DateTime<Utc>>,
}

/// The context for one replay. Clones share the same commands and task state.
#[derive(Clone)]
pub struct OrchestrationContext {
    state: Rc<RefCell<State>>,
}

impl OrchestrationContext {
    pub fn instance_id(&self) -> InstanceId {
        self.state.borrow().instance_id.clone()
    }

    pub fn execution_id(&self) -> Option<ExecutionId> {
        self.state.borrow().execution_id.clone()
    }

    pub fn name(&self) -> String {
        self.state.borrow().name.clone()
    }

    pub fn version(&self) -> String {
        self.state.borrow().version.clone()
    }

    /// The timestamp of the latest processed `OrchestratorStarted` event,
    /// not the system clock.
    pub fn current_time(&self) -> DateTime<Utc> {
        self.state.borrow().now
    }

    pub fn is_replaying(&self) -> bool {
        self.state.borrow().is_replaying
    }

    pub fn new_uuid(&self) -> Result<uuid::Uuid> {
        self.state.borrow_mut().new_uuid()
    }

    pub fn set_custom_status<T: Serialize>(&self, value: T) -> Result<()> {
        let value = serde_json::to_string(&value)?;
        let mut state = self.state.borrow_mut();
        state.ensure_open()?;
        state.custom_status = Some(value);
        Ok(())
    }

    pub fn clear_custom_status(&self) -> Result<()> {
        let mut state = self.state.borrow_mut();
        state.ensure_open()?;
        state.custom_status = None;
        Ok(())
    }

    pub fn call_activity<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        activity: &ActivityRef<I, O>,
        input: I,
    ) -> Result<DurableTask<O>> {
        self.call_activity_with_options(activity, input, ActivityOptions::default())
    }

    pub fn call_activity_with_options<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        activity: &ActivityRef<I, O>,
        input: I,
        options: ActivityOptions,
    ) -> Result<DurableTask<O>> {
        self.activity(&activity.key, input, options)
    }

    pub fn call_activity_named<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        key: &TaskKey,
        input: I,
        options: ActivityOptions,
    ) -> Result<DurableTask<O>> {
        self.activity(key, input, options)
    }

    fn activity<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        key: &TaskKey,
        input: I,
        options: ActivityOptions,
    ) -> Result<DurableTask<O>> {
        let operation = Operation::Activity(proto::ScheduleTaskAction {
            name: key.name.clone(),
            version: Some(key.version.clone()),
            input: Some(serde_json::to_string(&input)?),
            tags: options.tags.into_iter().collect(),
            ..Default::default()
        });
        let task = self
            .state
            .borrow_mut()
            .schedule(operation, options.retry_policy)?;
        Ok(task::from_task(&self.state, task, task::decode))
    }

    pub fn call_sub_orchestration<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        orchestration: &OrchestrationRef<I, O>,
        input: I,
        options: ChildOptions,
    ) -> Result<DurableTask<O>> {
        self.call_sub_orchestration_named(&orchestration.key, input, options)
    }

    pub fn call_sub_orchestration_named<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        key: &TaskKey,
        input: I,
        options: ChildOptions,
    ) -> Result<DurableTask<O>> {
        let operation = Operation::Child(proto::CreateSubOrchestrationAction {
            instance_id: options
                .instance_id
                .map(|id| id.as_str().to_owned())
                .unwrap_or_default(),
            name: key.name.clone(),
            version: Some(key.version.clone()),
            input: Some(serde_json::to_string(&input)?),
            tags: options.tags.into_iter().collect(),
            ..Default::default()
        });
        let task = self
            .state
            .borrow_mut()
            .schedule(operation, options.retry_policy)?;
        Ok(task::from_task(&self.state, task, task::decode))
    }

    pub fn create_timer(&self, deadline: DateTime<Utc>) -> Result<DurableTask<()>> {
        let task = self.state.borrow_mut().timer(deadline)?;
        Ok(task::from_task(&self.state, task, |_| Ok(())))
    }

    pub fn sleep(&self, delay: Duration) -> Result<DurableTask<()>> {
        let delay = chrono::Duration::from_std(delay)
            .map_err(|_| Error::InvalidArgument("timer duration is too large".into()))?;
        let deadline = self
            .current_time()
            .checked_add_signed(delay)
            .ok_or_else(|| Error::InvalidArgument("timer deadline is out of range".into()))?;
        self.create_timer(deadline)
    }

    /// Reads buffered events in arrival order. If several waits use the same
    /// name, the newest wait receives the next event, matching .NET behavior.
    /// Names are case-insensitive for ASCII letters. Each recorded event satisfies
    /// one wait, even if other events have the same name and payload.
    pub fn wait_for_event<T: DeserializeOwned + 'static>(
        &self,
        name: &str,
    ) -> Result<DurableTask<T>> {
        crate::types::validate_name(name)?;
        let task = self.state.borrow_mut().wait_for_event(name)?;
        Ok(task::from_task(&self.state, task, task::decode))
    }

    /// Wait for all tasks and return results in input order.
    pub fn join_all<T: 'static>(&self, tasks: Vec<DurableTask<T>>) -> DurableTask<Vec<T>> {
        task::join_all(&self.state, tasks)
    }

    /// Select the first completion recorded in history, including failures.
    /// The other task is returned so you can still await it or cancel it where supported.
    pub fn race<A: 'static, B: 'static>(
        &self,
        left: DurableTask<A>,
        right: DurableTask<B>,
    ) -> DurableTask<RaceResult<A, B>> {
        task::race(&self.state, left, right)
    }

    pub fn continue_as_new<I: Serialize, O>(
        &self,
        input: I,
        options: ContinueOptions,
    ) -> WorkflowResult<O> {
        let state = self.state.borrow();
        state.ensure_open()?;
        state.ensure_no_locks("continue-as-new")?;
        if let Some(version) = &options.new_version
            && !version.is_empty()
        {
            crate::types::validate_name(version)?;
        }
        Ok(Completion::ContinueAsNew(ContinueRequest {
            input: Some(serde_json::to_string(&input)?),
            options,
        }))
    }

    pub fn send_event<I: Serialize>(
        &self,
        instance: &InstanceId,
        name: &str,
        input: I,
    ) -> Result<()> {
        crate::types::validate_name(name)?;
        let action =
            proto::orchestrator_action::OrchestratorActionType::SendEvent(proto::SendEventAction {
                instance: Some(proto::OrchestrationInstance {
                    instance_id: instance.as_str().to_owned(),
                    execution_id: None,
                }),
                name: name.to_owned(),
                data: Some(serde_json::to_string(&input)?),
            });
        self.state.borrow_mut().command(action, None)?;
        Ok(())
    }

    pub fn call_entity<I: Serialize, O: DeserializeOwned + 'static>(
        &self,
        entity: &EntityId,
        operation: &str,
        input: I,
    ) -> Result<DurableTask<O>> {
        crate::types::validate_name(operation)?;
        let input = Some(serde_json::to_string(&input)?);
        let task = self
            .state
            .borrow_mut()
            .call_entity(entity, operation, input)?;
        Ok(task::from_task(&self.state, task, task::decode))
    }

    pub fn signal_entity<I: Serialize>(
        &self,
        entity: &EntityId,
        operation: &str,
        input: I,
    ) -> Result<()> {
        self.signal_entity_with_options(entity, operation, input, EntitySignalOptions::default())
    }

    pub fn signal_entity_with_options<I: Serialize>(
        &self,
        entity: &EntityId,
        operation: &str,
        input: I,
        options: EntitySignalOptions,
    ) -> Result<()> {
        crate::types::validate_name(operation)?;
        let input = Some(serde_json::to_string(&input)?);
        self.state
            .borrow_mut()
            .signal_entity(entity, operation, input, options)
    }

    /// Acquire locks after sorting entity IDs and removing duplicates.
    /// Release them with [`EntityLock::release`]. Dropping this future or its
    /// result does not unlock anything. Nested lock requests, child workflows,
    /// and calls outside the lock set are rejected.
    pub fn lock_entities(&self, entities: &[EntityId]) -> Result<DurableTask<EntityLock>> {
        let (task, section_id) = self.state.borrow_mut().lock_entities(entities)?;
        let context = self.clone();
        Ok(task::from_task(&self.state, task, move |_| {
            Ok(EntityLock {
                context,
                section_id,
            })
        }))
    }

    pub fn is_in_critical_section(&self) -> bool {
        self.state.borrow().has_locks()
    }
}

/// A held entity lock set. Call `release` to unlock it. Dropping this value does not unlock.
pub struct EntityLock {
    context: OrchestrationContext,
    section_id: String,
}

impl EntityLock {
    pub fn release(self) -> Result<()> {
        let mut state = self.context.state.borrow_mut();
        state.ensure_open()?;
        state.release_locks(&self.section_id)
    }
}

#[cfg(test)]
mod tests;
