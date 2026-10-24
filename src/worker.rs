use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
    time::Duration,
};

use futures::{FutureExt, future::BoxFuture};
use prost::Message;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::{
    ActivityRef, Connection, EntityId, Error, ExecutionId, InstanceId, OrchestrationRef, Result,
    TaskFailure, TaskKey, TraceContext,
    connection::Transport,
    entity::{self, Entity, EntityHandler},
    orchestration::{
        Completion, OrchestrationContext, OrchestrationFactory, WorkflowResult, replay,
    },
    proto,
};

#[derive(Clone, Debug)]
pub struct ActivityContext {
    pub instance_id: InstanceId,
    pub execution_id: Option<ExecutionId>,
    pub task_id: i32,
    pub cancellation: CancellationToken,
    /// Trace context supplied with the activity work item.
    pub trace_context: Option<TraceContext>,
    /// Tags supplied by the service. Some service versions save scheduling tags
    /// in history without including them in delivered activity requests.
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub max_concurrent_orchestrations: usize,
    pub max_concurrent_activities: usize,
    pub max_concurrent_entities: usize,
    pub rpc_timeout: Duration,
    pub shutdown_timeout: Duration,
    pub reconnect_delay: Duration,
    pub max_history_events: usize,
    pub max_history_bytes: usize,
    pub max_completion_bytes: usize,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            max_concurrent_orchestrations: 32,
            max_concurrent_activities: 64,
            max_concurrent_entities: 64,
            rpc_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(30),
            reconnect_delay: Duration::from_secs(1),
            max_history_events: 100_000,
            max_history_bytes: 64 * 1024 * 1024,
            max_completion_bytes: 4 * 1024 * 1024 - 64 * 1024,
        }
    }
}

impl WorkerOptions {
    fn validate(&self) -> Result<()> {
        for count in [
            self.max_concurrent_orchestrations,
            self.max_concurrent_activities,
            self.max_concurrent_entities,
        ] {
            if count == 0 || count > i32::MAX as usize {
                return Err(Error::InvalidArgument(
                    "worker concurrency must be between 1 and i32::MAX".into(),
                ));
            }
        }
        if self.rpc_timeout.is_zero()
            || self.shutdown_timeout.is_zero()
            || self.reconnect_delay.is_zero()
            || self.max_history_events == 0
            || self.max_history_bytes == 0
        {
            return Err(Error::InvalidArgument(
                "worker limits and timeouts must be positive".into(),
            ));
        }
        if !(1024..=4 * 1024 * 1024).contains(&self.max_completion_bytes) {
            return Err(Error::InvalidArgument(
                "completion size limit must be between 1 KiB and 4 MiB".into(),
            ));
        }
        Ok(())
    }
}

type ActivityHandler = Arc<
    dyn Fn(ActivityContext, Option<String>) -> BoxFuture<'static, Result<Option<String>>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
struct Registry {
    orchestrations: HashMap<TaskKey, OrchestrationFactory>,
    activities: HashMap<TaskKey, ActivityHandler>,
    entities: HashMap<String, EntityHandler>,
}

pub struct Worker {
    connection: Connection,
    options: WorkerOptions,
    registry: Registry,
}

impl Worker {
    pub fn new(connection: Connection) -> Self {
        Self {
            connection,
            options: WorkerOptions::default(),
            registry: Registry::default(),
        }
    }

    pub fn with_options(mut self, options: WorkerOptions) -> Result<Self> {
        options.validate()?;
        self.options = options;
        Ok(self)
    }

    pub fn register_orchestration<I, O, F, Fut>(
        &mut self,
        reference: &OrchestrationRef<I, O>,
        handler: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + 'static,
        O: Serialize + 'static,
        F: Fn(OrchestrationContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = WorkflowResult<O>> + 'static,
    {
        let key = reference.key.clone();
        if self.registry.orchestrations.contains_key(&key) {
            return Err(Error::InvalidArgument(format!(
                "orchestration already registered: {}",
                key.name
            )));
        }
        let handler = Arc::new(handler);
        self.registry.orchestrations.insert(
            key,
            Arc::new(move |context, input| {
                let handler = handler.clone();
                Box::pin(async move {
                    let input = serde_json::from_str(input.as_deref().unwrap_or("null"))?;
                    match handler(context, input).await? {
                        Completion::Complete(output) => {
                            Ok(Completion::Complete(Some(serde_json::to_string(&output)?)))
                        }
                        Completion::ContinueAsNew(next) => Ok(Completion::ContinueAsNew(next)),
                    }
                })
            }),
        );
        Ok(())
    }

    pub fn register_activity<I, O, F, Fut>(
        &mut self,
        reference: &ActivityRef<I, O>,
        handler: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(ActivityContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        let key = reference.key.clone();
        if self.registry.activities.contains_key(&key) {
            return Err(Error::InvalidArgument(format!(
                "activity already registered: {}",
                key.name
            )));
        }
        let handler = Arc::new(handler);
        self.registry.activities.insert(
            key,
            Arc::new(move |context, input| {
                let handler = handler.clone();
                Box::pin(async move {
                    let input = serde_json::from_str(input.as_deref().unwrap_or("null"))?;
                    Ok(Some(serde_json::to_string(
                        &handler(context, input).await?,
                    )?))
                })
            }),
        );
        Ok(())
    }

    pub fn register_entity<E: Entity>(&mut self, name: &str, handler: E) -> Result<()> {
        let name = EntityId::new(name, "")?.name().to_owned();
        if self.registry.entities.contains_key(&name) {
            return Err(Error::InvalidArgument(format!(
                "entity already registered: {name}"
            )));
        }
        self.registry
            .entities
            .insert(name, entity::handler(handler));
        Ok(())
    }

    pub async fn run_until(&self, shutdown: CancellationToken) -> Result<()> {
        self.options.validate()?;
        if self.registry.orchestrations.is_empty()
            && self.registry.activities.is_empty()
            && self.registry.entities.is_empty()
        {
            return Err(Error::InvalidArgument(
                "a worker must register at least one task".into(),
            ));
        }
        let id = uuid::Uuid::new_v4().to_string();
        let registry = Arc::new(self.registry.clone());
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let attempt = self.run_generation(&id, registry.clone(), &shutdown).await;
            match attempt {
                Ok(Generation::Stopped) => return Ok(()),
                Ok(Generation::Reconnect) => {
                    tracing::warn!(worker_id = %id, "worker stream disconnected")
                }
                Err(error) if shutdown.is_cancelled() => return Err(error),
                Err(error) if retryable(&error) => {
                    tracing::warn!(worker_id = %id, %error, "worker connection failed")
                }
                Err(error) => return Err(error),
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(self.options.reconnect_delay) => {}
            }
        }
    }

    async fn run_generation(
        &self,
        id: &str,
        registry: Arc<Registry>,
        shutdown: &CancellationToken,
    ) -> Result<Generation> {
        let initialize = async {
            let intake = self.connection.open(Some(id.to_owned())).await?;
            let completions = self.connection.open(Some(id.to_owned())).await?;
            let mut hello = intake.request(()).await?;
            hello.set_timeout(self.options.rpc_timeout);
            intake.client.clone().hello(hello).await?;
            let request = proto::GetWorkItemsRequest {
                max_concurrent_orchestration_work_items: if registry.orchestrations.is_empty() {
                    0
                } else {
                    self.options.max_concurrent_orchestrations as i32
                },
                max_concurrent_activity_work_items: if registry.activities.is_empty() {
                    0
                } else {
                    self.options.max_concurrent_activities as i32
                },
                max_concurrent_entity_work_items: if registry.entities.is_empty() {
                    0
                } else {
                    self.options.max_concurrent_entities as i32
                },
                capabilities: vec![proto::WorkerCapability::HistoryStreaming as i32],
                work_item_filters: Some(proto::WorkItemFilters {
                    orchestrations: task_filters(registry.orchestrations.keys())
                        .into_iter()
                        .map(|(name, versions)| proto::OrchestrationFilter { name, versions })
                        .collect(),
                    activities: task_filters(registry.activities.keys())
                        .into_iter()
                        .map(|(name, versions)| proto::ActivityFilter { name, versions })
                        .collect(),
                    entities: registry
                        .entities
                        .keys()
                        .cloned()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(|name| proto::EntityFilter { name })
                        .collect(),
                }),
            };
            let request = intake.request(request).await?;
            Ok::<_, Error>((intake, completions, request))
        };
        let (intake, completions, request) = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(Generation::Stopped),
            result = tokio::time::timeout(self.options.rpc_timeout, initialize) =>
                result.map_err(|_| Error::Timeout)??,
        };
        let mut subscriber = intake.client.clone();
        let mut stream = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(Generation::Stopped),
            result = subscriber.get_work_items(request) => result?.into_inner(),
        };
        let orchestrations = Arc::new(Semaphore::new(self.options.max_concurrent_orchestrations));
        let activities = Arc::new(Semaphore::new(self.options.max_concurrent_activities));
        let entities = Arc::new(Semaphore::new(self.options.max_concurrent_entities));
        let processing = CancellationToken::new();
        let mut jobs = JoinSet::<Result<()>>::new();
        let mut outcome = Ok(Generation::Stopped);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                finished = jobs.join_next(), if !jobs.is_empty() => {
                    if let Some(finished) = finished
                        && let Err(error) = joined(finished)
                    {
                        outcome = Err(error);
                        break;
                    }
                }
                item = stream.message() => {
                    let item = match item {
                        Ok(Some(item)) => item,
                        Ok(None) => { outcome = Ok(Generation::Reconnect); break; }
                        Err(error) => { outcome = Err(error.into()); break; }
                    };
                    if matches!(item.request, Some(proto::work_item::Request::HealthPing(_))) { continue; }
                    let kind = match WorkKind::of(&item) {
                        Ok(kind) => kind,
                        Err(error) => { outcome = Err(error); break; }
                    };
                    let slots = match kind {
                        WorkKind::Orchestration => orchestrations.clone(),
                        WorkKind::Activity => activities.clone(),
                        WorkKind::Entity => entities.clone(),
                    };
                    let permit = tokio::select! {
                        _ = shutdown.cancelled() => {
                            let transport = completions.clone();
                            let timeout = self.options.rpc_timeout;
                            jobs.spawn(async move {
                                abandon(&transport, kind, &item.completion_token, timeout).await
                            });
                            break;
                        },
                        permit = slots.acquire_owned() => match permit {
                            Ok(permit) => permit,
                            Err(_) => { outcome = Err(Error::Worker("worker semaphore closed".into())); break; }
                        }
                    };
                    let registry = registry.clone();
                    let intake = intake.clone();
                    let completions = completions.clone();
                    let options = self.options.clone();
                    let processing = processing.clone();
                    jobs.spawn(async move {
                        let _permit = permit;
                        process_work(item, registry, intake, completions, options, processing).await
                    }.instrument(tracing::info_span!("durabletask.work_item", worker_id = %id, kind = ?kind)));
                }
            }
        }
        processing.cancel();
        let mut drain_error = None;
        let drain = tokio::time::timeout(self.options.shutdown_timeout, async {
            while let Some(result) = jobs.join_next().await {
                if let Err(error) = joined(result) {
                    tracing::warn!(%error, "work item failed during worker drain");
                    drain_error.get_or_insert(error);
                }
            }
        })
        .await;
        if drain.is_err() {
            jobs.abort_all();
            while jobs.join_next().await.is_some() {}
            if shutdown.is_cancelled() {
                return Err(Error::Timeout);
            }
            return match outcome {
                Err(error) if !retryable(&error) => Err(error),
                _ => Ok(Generation::Reconnect),
            };
        }
        drop(stream);
        if outcome.is_ok()
            && let Some(error) = drain_error
        {
            return Err(error);
        }
        outcome
    }
}

enum Generation {
    Stopped,
    Reconnect,
}

#[derive(Clone, Copy, Debug)]
enum WorkKind {
    Orchestration,
    Activity,
    Entity,
}

impl WorkKind {
    fn of(item: &proto::WorkItem) -> Result<Self> {
        if item.completion_token.is_empty() {
            return Err(Error::Protocol(
                "work item is missing its completion token".into(),
            ));
        }
        match item.request {
            Some(proto::work_item::Request::OrchestratorRequest(_)) => Ok(Self::Orchestration),
            Some(proto::work_item::Request::ActivityRequest(_)) => Ok(Self::Activity),
            Some(
                proto::work_item::Request::EntityRequestV2(_)
                | proto::work_item::Request::EntityRequest(_),
            ) => Ok(Self::Entity),
            _ => Err(Error::Protocol("unknown work item type".into())),
        }
    }
}

enum WorkCompletion {
    Orchestration(proto::OrchestratorResponse),
    Activity(proto::ActivityResponse),
    Entity(proto::EntityBatchResult),
}

enum WorkExecution {
    Completed(Box<WorkCompletion>),
    Unregistered(TaskKey),
}

async fn process_work(
    item: proto::WorkItem,
    registry: Arc<Registry>,
    intake: Transport,
    completions: Transport,
    options: WorkerOptions,
    cancellation: CancellationToken,
) -> Result<()> {
    let kind = WorkKind::of(&item)?;
    let token = item.completion_token.clone();
    let execution = execute_work(item, registry, &intake, &options, cancellation.clone()).await;
    let result = match execution {
        Ok(WorkExecution::Completed(completion)) => {
            complete(&completions, *completion, &options).await
        }
        Ok(WorkExecution::Unregistered(key)) => {
            tracing::warn!(
                name = %key.name,
                version = %key.version,
                ?kind,
                "abandoning work with no registered handler"
            );
            tokio::select! {
                _ = cancellation.cancelled() => {}
                _ = tokio::time::sleep(options.reconnect_delay) => {}
            }
            return abandon(&completions, kind, &token, options.rpc_timeout).await;
        }
        Err(Error::Canceled) if cancellation.is_cancelled() => {
            tracing::debug!(?kind, "abandoning cooperatively canceled work");
            return abandon(&completions, kind, &token, options.rpc_timeout).await;
        }
        Err(error) => Err(error),
    };
    if let Err(error) = &result {
        tracing::error!(%error, ?kind, "work item failed");
        if let Err(abandon_error) = abandon(&completions, kind, &token, options.rpc_timeout).await {
            tracing::error!(%abandon_error, "work item abandonment failed");
        }
    }
    result
}

async fn execute_work(
    item: proto::WorkItem,
    registry: Arc<Registry>,
    intake: &Transport,
    options: &WorkerOptions,
    cancellation: CancellationToken,
) -> Result<WorkExecution> {
    match item
        .request
        .ok_or_else(|| Error::Protocol("empty work item".into()))?
    {
        proto::work_item::Request::ActivityRequest(request) => {
            let key = TaskKey {
                name: request.name,
                version: request.version.unwrap_or_default(),
            };
            let Some(handler) = registry.activities.get(&key) else {
                return Ok(WorkExecution::Unregistered(key));
            };
            let instance = request
                .orchestration_instance
                .ok_or_else(|| Error::Protocol("activity has no orchestration identity".into()))?;
            let context = ActivityContext {
                instance_id: InstanceId::new(instance.instance_id.clone())?,
                execution_id: instance.execution_id.map(ExecutionId::new).transpose()?,
                task_id: request.task_id,
                cancellation: cancellation.clone(),
                trace_context: request.parent_trace_context.map(|trace| TraceContext {
                    trace_parent: trace.trace_parent,
                    trace_state: trace.trace_state,
                }),
                tags: request.tags.into_iter().collect(),
            };
            let span = tracing::info_span!(
                "durabletask.activity",
                instance_id = %context.instance_id,
                execution_id = ?context.execution_id,
                task_id = context.task_id,
                name = %key.name,
                version = %key.version,
            );
            let result = AssertUnwindSafe(async { handler(context, request.input).await })
                .catch_unwind()
                .instrument(span)
                .await;
            let (result, failure) = match result {
                Ok(Ok(result)) => (result, None),
                Ok(Err(Error::Canceled)) if cancellation.is_cancelled() => {
                    return Err(Error::Canceled);
                }
                Ok(Err(error)) => (None, Some(TaskFailure::from(error).into_proto())),
                Err(panic) => (None, Some(panic_failure(panic).into_proto())),
            };
            let mut response = proto::ActivityResponse {
                instance_id: instance.instance_id,
                task_id: request.task_id,
                result,
                failure_details: failure,
                completion_token: item.completion_token,
            };
            if response.encoded_len() > options.max_completion_bytes {
                response.result = None;
                response.failure_details = Some(
                    TaskFailure::new(
                        "ActivityResponseTooLarge",
                        "reduce activity output or failure payload size",
                    )
                    .non_retriable()
                    .into_proto(),
                );
            }
            Ok(WorkExecution::Completed(Box::new(
                WorkCompletion::Activity(response),
            )))
        }
        proto::work_item::Request::OrchestratorRequest(mut request) => {
            if request.requires_history_streaming {
                request.past_events = stream_history(intake, &request, options).await?;
                request.requires_history_streaming = false;
            }
            if request
                .past_events
                .len()
                .saturating_add(request.new_events.len())
                > options.max_history_events
            {
                return Err(Error::Unsupported(
                    "orchestration history exceeds configured event limit".into(),
                ));
            }
            let history_bytes = request
                .past_events
                .iter()
                .chain(&request.new_events)
                .fold(0usize, |bytes, event| {
                    bytes.saturating_add(event.encoded_len())
                });
            if history_bytes > options.max_history_bytes {
                return Err(Error::Unsupported(
                    "orchestration history exceeds configured byte limit".into(),
                ));
            }
            let started = request
                .past_events
                .iter()
                .chain(&request.new_events)
                .find_map(|event| match &event.event_type {
                    Some(proto::history_event::EventType::ExecutionStarted(started)) => {
                        Some(started)
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    Error::Protocol("orchestration history has no start event".into())
                })?;
            let key = TaskKey {
                name: started.name.clone(),
                version: started.version.clone().unwrap_or_default(),
            };
            let Some(factory) = registry.orchestrations.get(&key).cloned() else {
                return Ok(WorkExecution::Unregistered(key));
            };
            let instance_id = request.instance_id.clone();
            let trace = request.orchestration_trace_context.clone();
            let parent_trace = started.parent_trace_context.clone();
            let span = tracing::info_span!(
                "durabletask.orchestration",
                instance_id = %instance_id,
                execution_id = ?request.execution_id,
                name = %key.name,
                version = %key.version,
            );
            let result = tokio::task::spawn_blocking(move || {
                let _entered = span.enter();
                std::panic::catch_unwind(AssertUnwindSafe(|| replay(&request, &factory)))
            })
            .await
            .map_err(|error| Error::Worker(error.to_string()))?;
            let mut response = match result {
                Ok(Ok(response)) => response,
                Ok(Err(
                    error @ (Error::Protocol(_)
                    | Error::Unsupported(_)
                    | Error::Rpc(_)
                    | Error::Transport(_)
                    | Error::Authentication(_)
                    | Error::Worker(_)),
                )) => return Err(error),
                Ok(Err(error)) => {
                    failed_orchestration(instance_id.clone(), TaskFailure::from(error))
                }
                Err(panic) => failed_orchestration(instance_id.clone(), panic_failure(panic)),
            };
            response.instance_id = instance_id.clone();
            response.completion_token = item.completion_token;
            response.orchestration_trace_context = trace;
            for action in &mut response.actions {
                use proto::orchestrator_action::OrchestratorActionType;
                match &mut action.orchestrator_action_type {
                    Some(OrchestratorActionType::ScheduleTask(task))
                        if task.parent_trace_context.is_none() =>
                    {
                        task.parent_trace_context = parent_trace.clone()
                    }
                    Some(OrchestratorActionType::CreateSubOrchestration(task))
                        if task.parent_trace_context.is_none() =>
                    {
                        task.parent_trace_context = parent_trace.clone()
                    }
                    _ => {}
                }
            }
            if response.encoded_len() > options.max_completion_bytes {
                let token = response.completion_token;
                response = failed_orchestration(
                    instance_id,
                    TaskFailure::new(
                        "OrchestratorResponseTooLarge",
                        "reduce fan-out or payload size",
                    )
                    .non_retriable(),
                );
                response.completion_token = token;
            }
            Ok(WorkExecution::Completed(Box::new(
                WorkCompletion::Orchestration(response),
            )))
        }
        request @ (proto::work_item::Request::EntityRequest(_)
        | proto::work_item::Request::EntityRequestV2(_)) => {
            let (id, request) = match request {
                proto::work_item::Request::EntityRequest(request) => (
                    EntityId::from_wire(&request.instance_id)?,
                    entity::Request::V1(request),
                ),
                proto::work_item::Request::EntityRequestV2(request) => (
                    EntityId::from_wire(&request.instance_id)?,
                    entity::Request::V2(request),
                ),
                _ => unreachable!("entity request variants were matched"),
            };
            let handler = registry
                .entities
                .get(id.name())
                .ok_or_else(|| Error::Unsupported(format!("unregistered entity {}", id.name())))?;
            let response = handler(
                request,
                cancellation,
                item.completion_token,
                options.max_completion_bytes,
            )
            .instrument(tracing::info_span!("durabletask.entity", entity_id = %id))
            .await?;
            if response.encoded_len() > options.max_completion_bytes {
                return Err(Error::Unsupported(
                    "entity batch failure exceeds completion limit".into(),
                ));
            }
            Ok(WorkExecution::Completed(Box::new(WorkCompletion::Entity(
                response,
            ))))
        }
        _ => Err(Error::Unsupported("unsupported worker request".into())),
    }
}

fn failed_orchestration(instance_id: String, failure: TaskFailure) -> proto::OrchestratorResponse {
    proto::OrchestratorResponse {
        instance_id,
        actions: vec![proto::OrchestratorAction {
            id: -1,
            orchestrator_action_type: Some(
                proto::orchestrator_action::OrchestratorActionType::CompleteOrchestration(
                    proto::CompleteOrchestrationAction {
                        orchestration_status: proto::OrchestrationStatus::Failed as i32,
                        failure_details: Some(failure.into_proto()),
                        ..Default::default()
                    },
                ),
            ),
        }],
        ..Default::default()
    }
}

fn panic_failure(panic: Box<dyn std::any::Any + Send>) -> TaskFailure {
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload");
    TaskFailure::new("RustPanic", message).non_retriable()
}

async fn stream_history(
    transport: &Transport,
    orchestration: &proto::OrchestratorRequest,
    options: &WorkerOptions,
) -> Result<Vec<proto::HistoryEvent>> {
    let mut request = transport
        .request(proto::StreamInstanceHistoryRequest {
            instance_id: orchestration.instance_id.clone(),
            execution_id: orchestration.execution_id.clone(),
            for_work_item_processing: true,
        })
        .await?;
    request.set_timeout(options.rpc_timeout);
    let mut stream = transport
        .client
        .clone()
        .stream_instance_history(request)
        .await?
        .into_inner();
    let mut events = Vec::new();
    let mut bytes = 0usize;
    while let Some(chunk) = stream.message().await? {
        bytes = bytes.saturating_add(chunk.encoded_len());
        if events.len().saturating_add(chunk.events.len()) > options.max_history_events
            || bytes > options.max_history_bytes
        {
            return Err(Error::Unsupported(
                "streamed history exceeds configured limits".into(),
            ));
        }
        events.extend(chunk.events);
    }
    Ok(events)
}

async fn complete(
    transport: &Transport,
    completion: WorkCompletion,
    options: &WorkerOptions,
) -> Result<()> {
    for attempt in 0..5 {
        let response = match &completion {
            WorkCompletion::Activity(response) => {
                let mut request = transport.request(response.clone()).await?;
                request.set_timeout(options.rpc_timeout);
                transport
                    .client
                    .clone()
                    .complete_activity_task(request)
                    .await
            }
            WorkCompletion::Orchestration(response) => {
                let mut request = transport.request(response.clone()).await?;
                request.set_timeout(options.rpc_timeout);
                transport
                    .client
                    .clone()
                    .complete_orchestrator_task(request)
                    .await
            }
            WorkCompletion::Entity(response) => {
                let mut request = transport.request(response.clone()).await?;
                request.set_timeout(options.rpc_timeout);
                transport.client.clone().complete_entity_task(request).await
            }
        };
        match response {
            Ok(_) => return Ok(()),
            Err(status) if status.code() == tonic::Code::NotFound => {
                tracing::warn!("completion token is no longer active; scheduler owns redelivery");
                return Ok(());
            }
            Err(status) if crate::error::rpc_is_transient(&status) && attempt < 4 => {
                tokio::time::sleep(Duration::from_millis(100 * (1 << attempt))).await;
            }
            Err(status) => return Err(status.into()),
        }
    }
    unreachable!("last completion attempt returns")
}

async fn abandon(
    transport: &Transport,
    kind: WorkKind,
    token: &str,
    timeout: Duration,
) -> Result<()> {
    macro_rules! abandon {
        ($request:ident, $method:ident) => {{
            let mut request = transport
                .request(proto::$request {
                    completion_token: token.into(),
                })
                .await?;
            request.set_timeout(timeout);
            transport.client.clone().$method(request).await.map(|_| ())
        }};
    }
    let result = match kind {
        WorkKind::Activity => abandon!(AbandonActivityTaskRequest, abandon_task_activity_work_item),
        WorkKind::Orchestration => abandon!(
            AbandonOrchestrationTaskRequest,
            abandon_task_orchestrator_work_item
        ),
        WorkKind::Entity => abandon!(AbandonEntityTaskRequest, abandon_task_entity_work_item),
    };
    match result {
        Err(status) if status.code() == tonic::Code::NotFound => Ok(()),
        result => result.map_err(Error::from),
    }
}

fn joined(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    result.map_err(|error| Error::Worker(error.to_string()))?
}

fn retryable(error: &Error) -> bool {
    matches!(error, Error::Transport(_) | Error::Timeout)
        || matches!(error, Error::Rpc(status) if crate::error::rpc_is_transient(status))
}

fn task_filters<'a>(keys: impl Iterator<Item = &'a TaskKey>) -> Vec<(String, Vec<String>)> {
    let mut filters = BTreeMap::<String, BTreeSet<String>>::new();
    for key in keys {
        filters
            .entry(key.name.clone())
            .or_default()
            .insert(key.version.clone());
    }
    filters
        .into_iter()
        .map(|(name, mut versions)| {
            if versions.contains("") {
                versions.clear();
            }
            (name, versions.into_iter().collect())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_duplicate_registrations() {
        let connection = Connection::emulator("http://localhost:8080", "test").unwrap();
        let mut worker = Worker::new(connection);
        let activity = ActivityRef::<(), ()>::new("activity").unwrap();
        worker
            .register_activity(&activity, |_, ()| async { Ok(()) })
            .unwrap();
        assert!(
            worker
                .register_activity(&activity, |_, ()| async { Ok(()) })
                .is_err()
        );
        let orchestration = OrchestrationRef::<(), ()>::new("flow").unwrap();
        worker
            .register_orchestration(&orchestration, |_, ()| async {
                Ok(Completion::Complete(()))
            })
            .unwrap();
        assert!(
            worker
                .register_orchestration(&orchestration, |_, ()| async {
                    Ok(Completion::Complete(()))
                })
                .is_err()
        );
    }

    #[test]
    fn invalid_limits_fail_before_connecting() {
        assert!(
            WorkerOptions {
                max_concurrent_activities: 0,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            WorkerOptions {
                shutdown_timeout: Duration::ZERO,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        for limit in [1023, 4 * 1024 * 1024 + 1] {
            assert!(
                WorkerOptions {
                    max_completion_bytes: limit,
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
    }

    #[test]
    fn retries_transport_sources_not_arbitrary_server_errors() {
        let expired = tonic::Status::from_error(Box::new(tonic::TimeoutExpired(())));
        assert!(retryable(&Error::Rpc(expired)));
        let disconnected = tonic::Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        )));
        assert!(retryable(&Error::Rpc(disconnected)));
        assert!(!retryable(&Error::Rpc(tonic::Status::unknown(
            "application error"
        ))));
        assert!(!retryable(&Error::Rpc(tonic::Status::cancelled(
            "server canceled the request"
        ))));
    }

    #[test]
    fn unversioned_registrations_require_a_name_only_service_filter() {
        let unversioned = TaskKey::new("work").unwrap();
        assert_eq!(
            task_filters([&unversioned].into_iter()),
            vec![("work".into(), vec![])]
        );
        let v1 = unversioned.clone().with_version("v1").unwrap();
        assert_eq!(
            task_filters([&v1, &unversioned].into_iter()),
            vec![("work".into(), vec![])]
        );
        assert_eq!(
            task_filters([&v1].into_iter()),
            vec![("work".into(), vec!["v1".into()])]
        );
    }
}
