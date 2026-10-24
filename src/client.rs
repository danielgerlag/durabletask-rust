//! Start, monitor, and manage orchestrations and entities.
//!
//! Every request has a timeout. Dropping or canceling a request does not terminate
//! an orchestration. Requests that change scheduler state are never automatically
//! retried. After a timeout, the service may have accepted the request but lost
//! its reply.

use std::{collections::BTreeMap, future::Future, time::Duration};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Channel};

use crate::{
    Connection, EntityId, Error, ExecutionId, Instance, InstanceId, OrchestrationRef, Payload,
    Result, TaskFailure,
    connection::Transport,
    proto::{self, task_hub_sidecar_service_client::TaskHubSidecarServiceClient},
    types::{datetime, timestamp, validate_name},
};

mod history;
pub use history::{
    HistoryEvent, HistoryEventKind, HistoryInstance, HistoryOptions, HistoryParent, HistoryTask,
    HistoryTrace,
};

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const WAIT_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// The scheduler's orchestration states. Unknown statuses returned by the service cause an error.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum RuntimeStatus {
    Running,
    Completed,
    ContinuedAsNew,
    Failed,
    Canceled,
    Terminated,
    Pending,
    Suspended,
}

impl RuntimeStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Terminated
        )
    }

    fn into_wire(self) -> i32 {
        (match self {
            Self::Running => proto::OrchestrationStatus::Running,
            Self::Completed => proto::OrchestrationStatus::Completed,
            Self::ContinuedAsNew => proto::OrchestrationStatus::ContinuedAsNew,
            Self::Failed => proto::OrchestrationStatus::Failed,
            Self::Canceled => proto::OrchestrationStatus::Canceled,
            Self::Terminated => proto::OrchestrationStatus::Terminated,
            Self::Pending => proto::OrchestrationStatus::Pending,
            Self::Suspended => proto::OrchestrationStatus::Suspended,
        }) as i32
    }
}

impl TryFrom<i32> for RuntimeStatus {
    type Error = Error;

    fn try_from(value: i32) -> Result<Self> {
        Ok(match proto::OrchestrationStatus::try_from(value) {
            Ok(proto::OrchestrationStatus::Running) => Self::Running,
            Ok(proto::OrchestrationStatus::Completed) => Self::Completed,
            Ok(proto::OrchestrationStatus::ContinuedAsNew) => Self::ContinuedAsNew,
            Ok(proto::OrchestrationStatus::Failed) => Self::Failed,
            Ok(proto::OrchestrationStatus::Canceled) => Self::Canceled,
            Ok(proto::OrchestrationStatus::Terminated) => Self::Terminated,
            Ok(proto::OrchestrationStatus::Pending) => Self::Pending,
            Ok(proto::OrchestrationStatus::Suspended) => Self::Suspended,
            Err(_) => {
                return Err(Error::Protocol(format!(
                    "unknown orchestration status {value}"
                )));
            }
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct InstanceMetadata {
    pub instance_id: InstanceId,
    pub execution_id: Option<ExecutionId>,
    pub parent_instance_id: Option<InstanceId>,
    pub name: String,
    pub version: Option<String>,
    pub runtime_status: RuntimeStatus,
    pub scheduled_start: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub input: Payload<Value>,
    pub output: Payload<Value>,
    pub custom_status: Payload<Value>,
    pub failure: Option<TaskFailure>,
    pub tags: BTreeMap<String, String>,
}

impl InstanceMetadata {
    pub fn decode_input<T: DeserializeOwned>(&self) -> Result<Payload<T>> {
        decode_payload(&self.input)
    }

    pub fn decode_output<T: DeserializeOwned>(&self) -> Result<Payload<T>> {
        decode_payload(&self.output)
    }
}

/// The saved outcome of a finished workflow.
///
/// Canceling a wait returns [`Error::Canceled`]. Reaching its timeout returns
/// [`Error::Timeout`]. Neither stops the workflow or changes it to
/// `Terminal::Canceled` or `Terminal::Terminated`.
#[derive(Clone, Debug, PartialEq)]
pub enum Terminal<O> {
    Completed {
        output: Payload<O>,
    },
    Failed {
        failure: TaskFailure,
    },
    Canceled {
        output: Payload<Value>,
        failure: Option<TaskFailure>,
    },
    Terminated {
        output: Payload<Value>,
        failure: Option<TaskFailure>,
    },
}

#[derive(Clone, Debug)]
pub struct StartOptions {
    pub instance_id: Option<InstanceId>,
    pub scheduled_start: Option<DateTime<Utc>>,
    pub tags: BTreeMap<String, String>,
    pub trace_context: Option<crate::TraceContext>,
    /// States in which an existing instance with the same ID may be replaced.
    /// An empty list uses the service's default reuse policy.
    pub reuse_statuses: Vec<RuntimeStatus>,
    pub timeout: Duration,
}

impl Default for StartOptions {
    fn default() -> Self {
        Self {
            instance_id: None,
            scheduled_start: None,
            tags: BTreeMap::new(),
            trace_context: None,
            reuse_statuses: Vec::new(),
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct GetOptions {
    pub include_payloads: bool,
    pub timeout: Duration,
}

impl Default for GetOptions {
    fn default() -> Self {
        Self {
            include_payloads: true,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WaitOptions {
    pub include_payloads: bool,
    pub timeout: Duration,
    pub cancellation: Option<CancellationToken>,
}

impl Default for WaitOptions {
    fn default() -> Self {
        Self {
            include_payloads: true,
            timeout: WAIT_TIMEOUT,
            cancellation: None,
        }
    }
}

/// One page of results. Pass the continuation token back unchanged with the same
/// filters to request the next page. The client does not fetch more pages automatically.
#[derive(Clone, Debug, PartialEq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub continuation: Option<String>,
}

#[derive(Clone, Debug)]
pub struct QueryOptions {
    pub statuses: Vec<RuntimeStatus>,
    pub created_from: Option<DateTime<Utc>>,
    pub created_to: Option<DateTime<Utc>>,
    pub task_hubs: Vec<String>,
    pub instance_id_prefix: Option<String>,
    pub include_payloads: bool,
    pub page_size: u32,
    pub continuation: Option<String>,
    pub timeout: Duration,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            statuses: Vec::new(),
            created_from: None,
            created_to: None,
            task_hubs: Vec::new(),
            instance_id_prefix: None,
            include_payloads: false,
            page_size: 100,
            continuation: None,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ListOptions {
    pub statuses: Vec<RuntimeStatus>,
    pub completed_from: Option<DateTime<Utc>>,
    pub completed_to: Option<DateTime<Utc>>,
    pub page_size: u32,
    pub continuation: Option<String>,
    pub timeout: Duration,
}

impl Default for ListOptions {
    fn default() -> Self {
        Self {
            statuses: Vec::new(),
            completed_from: None,
            completed_to: None,
            page_size: 100,
            continuation: None,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct EventOptions {
    pub timeout: Duration,
}

impl Default for EventOptions {
    fn default() -> Self {
        Self {
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TerminateOptions {
    /// `Absent` omits the output. `Present(Value::Null)` sends JSON null.
    /// `NotRequested` is not valid when setting output.
    pub output: Payload<Value>,
    pub recursive: bool,
    pub timeout: Duration,
}

impl Default for TerminateOptions {
    fn default() -> Self {
        Self {
            output: Payload::Absent,
            recursive: false,
            timeout: RPC_TIMEOUT,
        }
    }
}

/// Optional diagnostic text for suspend and resume requests.
#[derive(Clone, Debug)]
pub struct ReasonOptions {
    pub reason: Option<String>,
    pub timeout: Duration,
}

impl Default for ReasonOptions {
    fn default() -> Self {
        Self {
            reason: None,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RestartOptions {
    pub new_instance_id: bool,
    pub timeout: Duration,
}

impl Default for RestartOptions {
    fn default() -> Self {
        Self {
            new_instance_id: false,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PurgeOptions {
    pub recursive: bool,
    pub timeout: Duration,
}

impl Default for PurgeOptions {
    fn default() -> Self {
        Self {
            recursive: false,
            timeout: RPC_TIMEOUT,
        }
    }
}

/// An empty filter selects every instance permitted by the service.
#[derive(Clone, Debug, Default)]
pub struct PurgeFilter {
    pub created_from: Option<DateTime<Utc>>,
    pub created_to: Option<DateTime<Utc>>,
    pub statuses: Vec<RuntimeStatus>,
    /// How long the service may spend purging. Must be less than the RPC timeout.
    pub timeout: Option<Duration>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PurgeResult {
    pub deleted_instances: u32,
    /// `None` means that the service did not report whether the purge completed.
    pub complete: Option<bool>,
}

#[derive(Clone, Debug)]
pub struct SignalOptions {
    pub scheduled_time: Option<DateTime<Utc>>,
    pub trace_context: Option<crate::TraceContext>,
    /// The ID exposed as `EntityContext::request_id` when the entity receives the operation.
    /// Reusing an ID does not guarantee that the service discards duplicate signals.
    /// The client never retries the signal. Use this ID in the handler to identify repeated work.
    pub request_id: Option<uuid::Uuid>,
    pub timeout: Duration,
}

impl Default for SignalOptions {
    fn default() -> Self {
        Self {
            scheduled_time: None,
            trace_context: None,
            request_id: None,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct EntityGetOptions {
    pub include_state: bool,
    pub timeout: Duration,
}

impl Default for EntityGetOptions {
    fn default() -> Self {
        Self {
            include_state: true,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct EntityMetadata<S = Value> {
    pub id: EntityId,
    pub last_modified: Option<DateTime<Utc>>,
    pub backlog_queue_size: u32,
    pub locked_by: Option<InstanceId>,
    pub state: Payload<S>,
}

#[derive(Clone, Debug)]
pub struct EntityQueryOptions {
    /// Prefix of the scheduler ID, for example `@counter@` for an entity type.
    pub instance_id_prefix: Option<String>,
    pub modified_from: Option<DateTime<Utc>>,
    pub modified_to: Option<DateTime<Utc>>,
    pub include_state: bool,
    pub include_transient: bool,
    pub page_size: u32,
    pub continuation: Option<String>,
    pub timeout: Duration,
}

impl Default for EntityQueryOptions {
    fn default() -> Self {
        Self {
            instance_id_prefix: None,
            modified_from: None,
            modified_to: None,
            include_state: false,
            include_transient: false,
            page_size: 100,
            continuation: None,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug)]
pub struct EntityCleanupOptions {
    pub continuation: Option<String>,
    pub remove_empty_entities: bool,
    pub release_orphaned_locks: bool,
    pub timeout: Duration,
}

impl Default for EntityCleanupOptions {
    fn default() -> Self {
        Self {
            continuation: None,
            remove_empty_entities: true,
            release_orphaned_locks: true,
            timeout: RPC_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct EntityCleanupResult {
    pub continuation: Option<String>,
    pub empty_entities_removed: u32,
    pub orphaned_locks_released: u32,
}

/// A management client whose clones share the same connection.
#[derive(Clone)]
pub struct Client {
    transport: Transport,
}

impl Client {
    /// Opens the connection and sends a Hello request to check access.
    pub async fn connect(connection: Connection) -> Result<Self> {
        let client = Self {
            transport: connection.open(None).await?,
        };
        client
            .invoke((), RPC_TIMEOUT, |mut client, request| async move {
                client.hello(request).await
            })
            .await?;
        Ok(client)
    }

    pub async fn start<I: Serialize, O>(
        &self,
        task: &OrchestrationRef<I, O>,
        input: I,
        options: StartOptions,
    ) -> Result<Instance<O>> {
        let timeout = options.timeout;
        let request = start_request(task, input, options)?;
        let expected_id = request.instance_id.clone();
        let response = self
            .invoke(request, timeout, |mut client, request| async move {
                client.start_instance(request).await
            })
            .await?;
        ensure_id(&response.instance_id, &expected_id)?;
        Ok(Instance::new(wire_instance_id(response.instance_id)?))
    }

    pub async fn get(
        &self,
        id: &InstanceId,
        options: GetOptions,
    ) -> Result<Option<InstanceMetadata>> {
        let response = self
            .invoke(
                get_request(id, options.include_payloads),
                options.timeout,
                |mut client, request| async move { client.get_instance(request).await },
            )
            .await?;
        instance_response(response, id, options.include_payloads)
    }

    pub async fn wait<O: DeserializeOwned>(
        &self,
        instance: &Instance<O>,
        options: WaitOptions,
    ) -> Result<Terminal<O>> {
        let response =
            cancelable(
                options.cancellation.as_ref(),
                self.invoke(
                    get_request(instance.id(), options.include_payloads),
                    options.timeout,
                    |mut client, request| async move {
                        client.wait_for_instance_completion(request).await
                    },
                ),
            )
            .await?;
        let state = required_state_response(response, instance.id())?;
        terminal(state, options.include_payloads)
    }

    pub async fn wait_for_start(
        &self,
        id: &InstanceId,
        options: WaitOptions,
    ) -> Result<InstanceMetadata> {
        let response = cancelable(
            options.cancellation.as_ref(),
            self.invoke(
                get_request(id, options.include_payloads),
                options.timeout,
                |mut client, request| async move { client.wait_for_instance_start(request).await },
            ),
        )
        .await?;
        let metadata = required_instance_response(response, id, options.include_payloads)?;
        if metadata.runtime_status == RuntimeStatus::Pending {
            return Err(Error::Protocol(
                "wait-for-start returned an instance that is still pending".into(),
            ));
        }
        Ok(metadata)
    }

    pub async fn raise_event<I: Serialize>(
        &self,
        id: &InstanceId,
        name: &str,
        input: I,
        options: EventOptions,
    ) -> Result<()> {
        validate_name(name)?;
        self.invoke(
            proto::RaiseEventRequest {
                instance_id: id.to_string(),
                name: name.to_owned(),
                input: Some(serde_json::to_string(&input)?),
            },
            options.timeout,
            |mut client, request| async move { client.raise_event(request).await },
        )
        .await?;
        Ok(())
    }

    pub async fn terminate(&self, id: &InstanceId, options: TerminateOptions) -> Result<()> {
        self.invoke(
            proto::TerminateRequest {
                instance_id: id.to_string(),
                output: encode_payload(options.output)?,
                recursive: options.recursive,
            },
            options.timeout,
            |mut client, request| async move { client.terminate_instance(request).await },
        )
        .await?;
        Ok(())
    }

    pub async fn suspend(&self, id: &InstanceId, options: ReasonOptions) -> Result<()> {
        self.invoke(
            proto::SuspendRequest {
                instance_id: id.to_string(),
                reason: options.reason,
            },
            options.timeout,
            |mut client, request| async move { client.suspend_instance(request).await },
        )
        .await?;
        Ok(())
    }

    pub async fn resume(&self, id: &InstanceId, options: ReasonOptions) -> Result<()> {
        self.invoke(
            proto::ResumeRequest {
                instance_id: id.to_string(),
                reason: options.reason,
            },
            options.timeout,
            |mut client, request| async move { client.resume_instance(request).await },
        )
        .await?;
        Ok(())
    }

    /// Calls the service's restart operation rather than combining terminate
    /// and start requests. Unsupported services return [`Error::Unsupported`].
    pub async fn restart<O>(
        &self,
        instance: &Instance<O>,
        options: RestartOptions,
    ) -> Result<Instance<O>> {
        let response = self
            .invoke(
                proto::RestartInstanceRequest {
                    instance_id: instance.id().to_string(),
                    restart_with_new_instance_id: options.new_instance_id,
                },
                options.timeout,
                |mut client, request| async move { client.restart_instance(request).await },
            )
            .await?;
        if !options.new_instance_id {
            ensure_id(&response.instance_id, instance.id().as_str())?;
        }
        Ok(Instance::new(wire_instance_id(response.instance_id)?))
    }

    pub async fn query(&self, options: QueryOptions) -> Result<Page<InstanceMetadata>> {
        let query = instance_query(&options)?;
        let response = self
            .invoke(
                proto::QueryInstancesRequest { query: Some(query) },
                options.timeout,
                |mut client, request| async move { client.query_instances(request).await },
            )
            .await?;
        Ok(Page {
            items: response
                .orchestration_state
                .into_iter()
                .map(|state| instance_metadata(state, options.include_payloads))
                .collect::<Result<_>>()?,
            continuation: response_continuation(response.continuation_token)?,
        })
    }

    pub async fn list(&self, options: ListOptions) -> Result<Page<InstanceId>> {
        validate_range(options.completed_from, options.completed_to)?;
        validate_continuation(options.continuation.as_deref())?;
        let response = self
            .invoke(
                proto::ListInstanceIdsRequest {
                    runtime_status: wire_statuses(&options.statuses),
                    completed_time_from: options.completed_from.map(timestamp),
                    completed_time_to: options.completed_to.map(timestamp),
                    page_size: page_size(options.page_size)?,
                    last_instance_key: options.continuation,
                },
                options.timeout,
                |mut client, request| async move { client.list_instance_ids(request).await },
            )
            .await?;
        Ok(Page {
            items: response
                .instance_ids
                .into_iter()
                .map(wire_instance_id)
                .collect::<Result<_>>()?,
            continuation: response_continuation(response.last_instance_key)?,
        })
    }

    pub async fn purge(&self, id: &InstanceId, options: PurgeOptions) -> Result<PurgeResult> {
        self.purge_request(
            proto::purge_instances_request::Request::InstanceId(id.to_string()),
            options,
        )
        .await
    }

    pub async fn purge_by_filter(
        &self,
        filter: PurgeFilter,
        options: PurgeOptions,
    ) -> Result<PurgeResult> {
        let filter = purge_filter(filter, options.timeout)?;
        self.purge_request(
            proto::purge_instances_request::Request::PurgeInstanceFilter(filter),
            options,
        )
        .await
    }

    /// Purges one to 500 orchestration instances by ID.
    pub async fn purge_batch(
        &self,
        ids: &[InstanceId],
        options: PurgeOptions,
    ) -> Result<PurgeResult> {
        self.purge_request(
            proto::purge_instances_request::Request::InstanceBatch(instance_batch(ids)?),
            options,
        )
        .await
    }

    pub async fn signal_entity<I: Serialize>(
        &self,
        id: &EntityId,
        operation: &str,
        input: I,
        options: SignalOptions,
    ) -> Result<()> {
        validate_name(operation)?;
        validate_optional_date(options.scheduled_time)?;
        if let Some(trace) = &options.trace_context {
            trace.validate()?;
        }
        self.invoke(
            proto::SignalEntityRequest {
                instance_id: id.to_string(),
                name: operation.to_owned(),
                input: Some(serde_json::to_string(&input)?),
                request_id: options
                    .request_id
                    .unwrap_or_else(uuid::Uuid::new_v4)
                    .to_string(),
                scheduled_time: options.scheduled_time.map(timestamp),
                request_time: Some(timestamp(Utc::now())),
                parent_trace_context: options.trace_context.map(crate::TraceContext::into_proto),
            },
            options.timeout,
            |mut client, request| async move { client.signal_entity(request).await },
        )
        .await?;
        Ok(())
    }

    /// Returns `None` when no entity state exists. Query with `include_transient`
    /// to inspect entities that have queued work or locks but no saved state.
    pub async fn get_entity<S: DeserializeOwned>(
        &self,
        id: &EntityId,
        options: EntityGetOptions,
    ) -> Result<Option<EntityMetadata<S>>> {
        let response = self
            .invoke(
                proto::GetEntityRequest {
                    instance_id: id.to_string(),
                    include_state: options.include_state,
                },
                options.timeout,
                |mut client, request| async move { client.get_entity(request).await },
            )
            .await?;
        if !response.exists {
            return Ok(None);
        }
        let entity = response
            .entity
            .ok_or_else(|| Error::Protocol("entity response is missing metadata".into()))?;
        ensure_id(&entity.instance_id, &id.to_string())?;
        entity_metadata(entity, options.include_state).map(Some)
    }

    pub async fn query_entities<S: DeserializeOwned>(
        &self,
        options: EntityQueryOptions,
    ) -> Result<Page<EntityMetadata<S>>> {
        let query = entity_query(&options)?;
        let response = self
            .invoke(
                proto::QueryEntitiesRequest { query: Some(query) },
                options.timeout,
                |mut client, request| async move { client.query_entities(request).await },
            )
            .await?;
        Ok(Page {
            items: response
                .entities
                .into_iter()
                .map(|entity| entity_metadata(entity, options.include_state))
                .collect::<Result<_>>()?,
            continuation: response_continuation(response.continuation_token)?,
        })
    }

    /// Cleans up one page and returns a token for the next page, if any.
    pub async fn clean_entity_storage(
        &self,
        options: EntityCleanupOptions,
    ) -> Result<EntityCleanupResult> {
        validate_continuation(options.continuation.as_deref())?;
        if !options.remove_empty_entities && !options.release_orphaned_locks {
            return Err(Error::InvalidArgument(
                "entity cleanup must enable at least one cleanup operation".into(),
            ));
        }
        let response = self
            .invoke(
                proto::CleanEntityStorageRequest {
                    continuation_token: options.continuation,
                    remove_empty_entities: options.remove_empty_entities,
                    release_orphaned_locks: options.release_orphaned_locks,
                },
                options.timeout,
                |mut client, request| async move { client.clean_entity_storage(request).await },
            )
            .await?;
        Ok(EntityCleanupResult {
            continuation: response_continuation(response.continuation_token)?,
            empty_entities_removed: count(
                response.empty_entities_removed,
                "empty entities removed",
            )?,
            orphaned_locks_released: count(
                response.orphaned_locks_released,
                "orphaned locks released",
            )?,
        })
    }

    async fn purge_request(
        &self,
        request: proto::purge_instances_request::Request,
        options: PurgeOptions,
    ) -> Result<PurgeResult> {
        let response = self
            .invoke(
                proto::PurgeInstancesRequest {
                    request: Some(request),
                    recursive: options.recursive,
                    is_orchestration: true,
                },
                options.timeout,
                |mut client, request| async move { client.purge_instances(request).await },
            )
            .await?;
        Ok(PurgeResult {
            deleted_instances: count(response.deleted_instance_count, "deleted instances")?,
            complete: response.is_complete,
        })
    }

    async fn invoke<M, R, F, Fut>(&self, message: M, timeout: Duration, call: F) -> Result<R>
    where
        F: FnOnce(TaskHubSidecarServiceClient<Channel>, Request<M>) -> Fut,
        Fut: Future<Output = std::result::Result<Response<R>, Status>>,
    {
        with_deadline(timeout, async {
            let mut request = self.transport.request(message).await?;
            request.set_timeout(timeout);
            call(self.transport.client.clone(), request)
                .await
                .map(Response::into_inner)
                .map_err(rpc_error)
        })
        .await
    }
}

fn start_request<I: Serialize, O>(
    task: &OrchestrationRef<I, O>,
    input: I,
    options: StartOptions,
) -> Result<proto::CreateInstanceRequest> {
    validate_timeout(options.timeout)?;
    validate_optional_date(options.scheduled_start)?;
    if let Some(trace) = &options.trace_context {
        trace.validate()?;
    }
    for (key, value) in &options.tags {
        validate_name(key)?;
        if value.chars().any(char::is_control) {
            return Err(Error::InvalidArgument(
                "tag values must not contain control characters".into(),
            ));
        }
    }
    Ok(proto::CreateInstanceRequest {
        instance_id: options
            .instance_id
            .map(String::from)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        name: task.key.name.clone(),
        version: (!task.key.version.is_empty()).then(|| task.key.version.clone()),
        input: Some(serde_json::to_string(&input)?),
        scheduled_start_timestamp: options.scheduled_start.map(timestamp),
        orchestration_id_reuse_policy: (!options.reuse_statuses.is_empty()).then(|| {
            proto::OrchestrationIdReusePolicy {
                replaceable_status: wire_statuses(&options.reuse_statuses),
            }
        }),
        execution_id: None,
        tags: options.tags.into_iter().collect(),
        parent_trace_context: options.trace_context.map(crate::TraceContext::into_proto),
        request_time: Some(timestamp(Utc::now())),
    })
}

fn get_request(id: &InstanceId, include_payloads: bool) -> proto::GetInstanceRequest {
    proto::GetInstanceRequest {
        instance_id: id.to_string(),
        get_inputs_and_outputs: include_payloads,
    }
}

fn instance_query(options: &QueryOptions) -> Result<proto::InstanceQuery> {
    validate_range(options.created_from, options.created_to)?;
    validate_continuation(options.continuation.as_deref())?;
    validate_optional_name(options.instance_id_prefix.as_deref())?;
    for hub in &options.task_hubs {
        validate_name(hub)?;
    }
    Ok(proto::InstanceQuery {
        runtime_status: wire_statuses(&options.statuses),
        created_time_from: options.created_from.map(timestamp),
        created_time_to: options.created_to.map(timestamp),
        task_hub_names: options.task_hubs.clone(),
        max_instance_count: page_size(options.page_size)?,
        continuation_token: options.continuation.clone(),
        instance_id_prefix: options.instance_id_prefix.clone(),
        fetch_inputs_and_outputs: options.include_payloads,
    })
}

fn entity_query(options: &EntityQueryOptions) -> Result<proto::EntityQuery> {
    validate_range(options.modified_from, options.modified_to)?;
    validate_continuation(options.continuation.as_deref())?;
    validate_optional_name(options.instance_id_prefix.as_deref())?;
    Ok(proto::EntityQuery {
        instance_id_starts_with: options.instance_id_prefix.clone(),
        last_modified_from: options.modified_from.map(timestamp),
        last_modified_to: options.modified_to.map(timestamp),
        include_state: options.include_state,
        include_transient: options.include_transient,
        page_size: Some(page_size(options.page_size)?),
        continuation_token: options.continuation.clone(),
    })
}

fn purge_filter(filter: PurgeFilter, rpc_timeout: Duration) -> Result<proto::PurgeInstanceFilter> {
    validate_range(filter.created_from, filter.created_to)?;
    let timeout = filter
        .timeout
        .map(|timeout| {
            validate_timeout(timeout)?;
            if timeout >= rpc_timeout {
                return Err(Error::InvalidArgument(
                    "purge work budget must be shorter than the RPC timeout".into(),
                ));
            }
            Ok(prost_types::Duration {
                seconds: timeout.as_secs() as i64,
                nanos: timeout.subsec_nanos() as i32,
            })
        })
        .transpose()?;
    Ok(proto::PurgeInstanceFilter {
        created_time_from: filter.created_from.map(timestamp),
        created_time_to: filter.created_to.map(timestamp),
        runtime_status: wire_statuses(&filter.statuses),
        timeout,
    })
}

fn instance_batch(ids: &[InstanceId]) -> Result<proto::InstanceBatch> {
    if !(1..=500).contains(&ids.len()) {
        return Err(Error::InvalidArgument(
            "a purge batch must contain between 1 and 500 instance IDs".into(),
        ));
    }
    Ok(proto::InstanceBatch {
        instance_ids: ids.iter().map(ToString::to_string).collect(),
    })
}

fn instance_response(
    response: proto::GetInstanceResponse,
    expected: &InstanceId,
    include_payloads: bool,
) -> Result<Option<InstanceMetadata>> {
    response_state(response, expected)?
        .map(|state| instance_metadata(state, include_payloads))
        .transpose()
}

fn response_state(
    response: proto::GetInstanceResponse,
    expected: &InstanceId,
) -> Result<Option<proto::OrchestrationState>> {
    if !response.exists {
        if response.orchestration_state.is_some() {
            return Err(Error::Protocol(
                "instance response contains metadata but exists is false".into(),
            ));
        }
        return Ok(None);
    }
    let state = response
        .orchestration_state
        .ok_or_else(|| Error::Protocol("instance response is missing metadata".into()))?;
    ensure_id(&state.instance_id, expected.as_str())?;
    Ok(Some(state))
}

fn required_instance_response(
    response: proto::GetInstanceResponse,
    expected: &InstanceId,
    include_payloads: bool,
) -> Result<InstanceMetadata> {
    instance_metadata(
        required_state_response(response, expected)?,
        include_payloads,
    )
}

fn required_state_response(
    response: proto::GetInstanceResponse,
    expected: &InstanceId,
) -> Result<proto::OrchestrationState> {
    response_state(response, expected)?.ok_or_else(|| {
        Error::Rpc(Status::not_found(format!(
            "instance {expected} does not exist"
        )))
    })
}

fn instance_metadata(
    state: proto::OrchestrationState,
    include_payloads: bool,
) -> Result<InstanceMetadata> {
    validate_name(&state.name)
        .map_err(|_| Error::Protocol("instance metadata contains an invalid task name".into()))?;
    Ok(InstanceMetadata {
        instance_id: wire_instance_id(state.instance_id)?,
        execution_id: state.execution_id.map(wire_execution_id).transpose()?,
        parent_instance_id: state.parent_instance_id.map(wire_instance_id).transpose()?,
        name: state.name,
        version: state.version,
        runtime_status: RuntimeStatus::try_from(state.orchestration_status)?,
        scheduled_start: state.scheduled_start_timestamp.map(datetime).transpose()?,
        created_at: state.created_timestamp.map(datetime).transpose()?,
        updated_at: state.last_updated_timestamp.map(datetime).transpose()?,
        completed_at: state.completed_timestamp.map(datetime).transpose()?,
        input: Payload::from_raw(state.input.as_deref(), include_payloads)?,
        output: Payload::from_raw(state.output.as_deref(), include_payloads)?,
        custom_status: Payload::from_raw(state.custom_status.as_deref(), include_payloads)?,
        failure: state
            .failure_details
            .map(TaskFailure::from_proto)
            .transpose()?,
        tags: state.tags.into_iter().collect(),
    })
}

fn entity_metadata<S: DeserializeOwned>(
    entity: proto::EntityMetadata,
    include_state: bool,
) -> Result<EntityMetadata<S>> {
    Ok(EntityMetadata {
        id: wire_entity_id(&entity.instance_id)?,
        last_modified: entity.last_modified_time.map(datetime).transpose()?,
        backlog_queue_size: count(entity.backlog_queue_size, "entity backlog queue size")?,
        locked_by: entity.locked_by.map(wire_instance_id).transpose()?,
        state: Payload::from_raw(entity.serialized_state.as_deref(), include_state)?,
    })
}

fn terminal<O: DeserializeOwned>(
    state: proto::OrchestrationState,
    include_payloads: bool,
) -> Result<Terminal<O>> {
    let failure = state
        .failure_details
        .map(TaskFailure::from_proto)
        .transpose()?;
    Ok(match RuntimeStatus::try_from(state.orchestration_status)? {
        RuntimeStatus::Completed => {
            if failure.is_some() {
                return Err(Error::Protocol(
                    "completed instance unexpectedly contains failure details".into(),
                ));
            }
            Terminal::Completed {
                output: Payload::from_raw(state.output.as_deref(), include_payloads)?,
            }
        }
        RuntimeStatus::Failed => Terminal::Failed {
            failure: failure.ok_or_else(|| {
                Error::Protocol("failed instance is missing failure details".into())
            })?,
        },
        RuntimeStatus::Canceled => Terminal::Canceled {
            output: Payload::from_raw(state.output.as_deref(), include_payloads)?,
            failure,
        },
        RuntimeStatus::Terminated => Terminal::Terminated {
            output: Payload::from_raw(state.output.as_deref(), include_payloads)?,
            failure,
        },
        status => {
            return Err(Error::Protocol(format!(
                "wait-for-completion returned nonterminal status {status:?}"
            )));
        }
    })
}

fn decode_payload<T: DeserializeOwned>(payload: &Payload<Value>) -> Result<Payload<T>> {
    Ok(match payload {
        Payload::NotRequested => Payload::NotRequested,
        Payload::Absent => Payload::Absent,
        Payload::Present(value) => Payload::Present(serde_json::from_value(value.clone())?),
    })
}

fn encode_payload<T: Serialize>(payload: Payload<T>) -> Result<Option<String>> {
    match payload {
        Payload::NotRequested => Err(Error::InvalidArgument(
            "NotRequested is a read state and cannot be sent as a payload".into(),
        )),
        Payload::Absent => Ok(None),
        Payload::Present(value) => Ok(Some(serde_json::to_string(&value)?)),
    }
}

fn wire_statuses(statuses: &[RuntimeStatus]) -> Vec<i32> {
    statuses
        .iter()
        .copied()
        .map(RuntimeStatus::into_wire)
        .collect()
}

fn wire_instance_id(value: String) -> Result<InstanceId> {
    InstanceId::new(value)
        .map_err(|_| Error::Protocol("service returned an invalid instance ID".into()))
}

fn wire_execution_id(value: String) -> Result<ExecutionId> {
    ExecutionId::new(value)
        .map_err(|_| Error::Protocol("service returned an invalid execution ID".into()))
}

fn wire_entity_id(value: &str) -> Result<EntityId> {
    EntityId::from_wire(value)
        .map_err(|_| Error::Protocol("service returned an invalid entity ID".into()))
}

fn ensure_id(actual: &str, expected: &str) -> Result<()> {
    if actual != expected {
        return Err(Error::Protocol(
            "response instance ID does not match the requested instance".into(),
        ));
    }
    Ok(())
}

fn count(value: i32, field: &str) -> Result<u32> {
    u32::try_from(value)
        .map_err(|_| Error::Protocol(format!("service returned a negative {field}")))
}

fn page_size(value: u32) -> Result<i32> {
    if value == 0 {
        return Err(Error::InvalidArgument("page size must be positive".into()));
    }
    i32::try_from(value)
        .map_err(|_| Error::InvalidArgument("page size exceeds the protocol limit".into()))
}

fn validate_timeout(timeout: Duration) -> Result<()> {
    if timeout.is_zero() || timeout > MAX_TIMEOUT {
        return Err(Error::InvalidArgument(
            "timeout must be greater than zero and at most 24 hours".into(),
        ));
    }
    Ok(())
}

fn validate_optional_date(value: Option<DateTime<Utc>>) -> Result<()> {
    if let Some(value) = value {
        datetime(timestamp(value)).map_err(|_| {
            Error::InvalidArgument("date must be within years 0001 through 9999".into())
        })?;
    }
    Ok(())
}

fn validate_range(from: Option<DateTime<Utc>>, to: Option<DateTime<Utc>>) -> Result<()> {
    validate_optional_date(from)?;
    validate_optional_date(to)?;
    if let (Some(from), Some(to)) = (from, to)
        && from > to
    {
        return Err(Error::InvalidArgument(
            "date range start must not be after its end".into(),
        ));
    }
    Ok(())
}

fn validate_optional_name(value: Option<&str>) -> Result<()> {
    if let Some(value) = value {
        validate_name(value)?;
    }
    Ok(())
}

fn validate_continuation(value: Option<&str>) -> Result<()> {
    if let Some(value) = value
        && (value.trim().is_empty() || value.chars().any(char::is_control))
    {
        return Err(Error::InvalidArgument(
            "continuation must be nonempty and contain no control characters".into(),
        ));
    }
    Ok(())
}

fn response_continuation(value: Option<String>) -> Result<Option<String>> {
    // Several service versions encode the end of a query as an empty wrapper.
    let value = value.filter(|value| !value.is_empty());
    validate_continuation(value.as_deref())
        .map_err(|_| Error::Protocol("service returned an invalid continuation".into()))?;
    Ok(value)
}

fn rpc_error(status: Status) -> Error {
    if crate::error::rpc_timed_out(&status) {
        return Error::Timeout;
    }
    match status.code() {
        tonic::Code::Cancelled => Error::Canceled,
        tonic::Code::Unimplemented => Error::Unsupported(status.message().to_owned()),
        _ => Error::Rpc(status),
    }
}

async fn cancelable<T>(
    cancellation: Option<&CancellationToken>,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    match cancellation {
        Some(token) => tokio::select! {
            biased;
            () = token.cancelled() => Err(Error::Canceled),
            result = future => result,
        },
        None => future.await,
    }
}

async fn with_deadline<T>(timeout: Duration, future: impl Future<Output = Result<T>>) -> Result<T> {
    validate_timeout(timeout)?;
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| Error::Timeout)?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(status: RuntimeStatus) -> proto::OrchestrationState {
        proto::OrchestrationState {
            instance_id: "instance-1".into(),
            name: "test-workflow".into(),
            orchestration_status: status.into_wire(),
            ..Default::default()
        }
    }

    fn id() -> InstanceId {
        InstanceId::new("instance-1").unwrap()
    }

    #[test]
    fn runtime_status_mapping_is_exhaustive_and_rejects_unknown_values() {
        for (wire, expected) in [
            (0, RuntimeStatus::Running),
            (1, RuntimeStatus::Completed),
            (2, RuntimeStatus::ContinuedAsNew),
            (3, RuntimeStatus::Failed),
            (4, RuntimeStatus::Canceled),
            (5, RuntimeStatus::Terminated),
            (6, RuntimeStatus::Pending),
            (7, RuntimeStatus::Suspended),
        ] {
            assert_eq!(RuntimeStatus::try_from(wire).unwrap(), expected);
            assert_eq!(expected.into_wire(), wire);
            assert_eq!(expected.is_terminal(), matches!(wire, 1 | 3 | 4 | 5));
        }
        for wire in [-1, 8, i32::MAX] {
            assert!(matches!(
                RuntimeStatus::try_from(wire),
                Err(Error::Protocol(_))
            ));
        }
    }

    #[test]
    fn start_uses_typed_reference_version_and_explicit_options() {
        let task = OrchestrationRef::<Value, Value>::new("test-workflow")
            .unwrap()
            .with_version("v2")
            .unwrap();
        let scheduled = DateTime::from_timestamp(1_800_000_000, 123_456_789).unwrap();
        let trace = crate::TraceContext {
            trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
            trace_state: Some("vendor=opaque".into()),
        };
        let request = start_request(
            &task,
            Value::Null,
            StartOptions {
                instance_id: Some(id()),
                scheduled_start: Some(scheduled),
                tags: BTreeMap::from([("owner".into(), "test".into())]),
                trace_context: Some(trace.clone()),
                reuse_statuses: vec![RuntimeStatus::Failed, RuntimeStatus::Terminated],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(request.instance_id, "instance-1");
        assert_eq!(request.name, "test-workflow");
        assert_eq!(request.version.as_deref(), Some("v2"));
        assert_eq!(request.input.as_deref(), Some("null"));
        assert_eq!(
            datetime(request.scheduled_start_timestamp.unwrap()).unwrap(),
            scheduled
        );
        assert_eq!(request.tags.get("owner").unwrap(), "test");
        assert_eq!(request.parent_trace_context, Some(trace.into_proto()));
        assert_eq!(
            request
                .orchestration_id_reuse_policy
                .unwrap()
                .replaceable_status,
            vec![3, 5]
        );
        assert!(request.request_time.is_some());
    }

    #[test]
    fn start_defaults_have_unique_ids_no_version_or_reuse_override() {
        let task = OrchestrationRef::<(), ()>::new("test-workflow").unwrap();
        let first = start_request(&task, (), StartOptions::default()).unwrap();
        let second = start_request(&task, (), StartOptions::default()).unwrap();
        assert_ne!(first.instance_id, second.instance_id);
        assert!(uuid::Uuid::parse_str(&first.instance_id).is_ok());
        assert_eq!(first.version, None);
        assert_eq!(first.orchestration_id_reuse_policy, None);
        assert_eq!(first.scheduled_start_timestamp, None);
        assert_eq!(first.input.as_deref(), Some("null"));
    }

    #[test]
    fn start_rejects_invalid_tags_and_scheduled_dates() {
        let task = OrchestrationRef::<(), ()>::new("test-workflow").unwrap();
        for (key, value) in [("", "value"), ("key\n", ""), ("key", "line\nbreak")] {
            assert!(
                start_request(
                    &task,
                    (),
                    StartOptions {
                        tags: BTreeMap::from([(key.into(), value.into())]),
                        ..Default::default()
                    }
                )
                .is_err()
            );
        }
        assert!(
            start_request(
                &task,
                (),
                StartOptions {
                    scheduled_start: DateTime::from_timestamp(253_402_300_800, 0),
                    ..Default::default()
                }
            )
            .is_err()
        );
    }

    #[test]
    fn metadata_preserves_absent_null_and_not_requested_payloads() {
        let mut raw = state(RuntimeStatus::Completed);
        raw.input = Some("null".into());
        raw.custom_status = Some(r#"{"step":2}"#.into());
        let metadata = instance_metadata(raw.clone(), true).unwrap();
        assert_eq!(metadata.input, Payload::Present(Value::Null));
        assert_eq!(metadata.output, Payload::Absent);
        assert_eq!(
            metadata.custom_status,
            Payload::Present(serde_json::json!({"step": 2}))
        );
        assert_eq!(
            metadata.decode_input::<Option<u32>>().unwrap(),
            Payload::Present(None)
        );
        assert_eq!(metadata.decode_output::<u32>().unwrap(), Payload::Absent);
        raw.input = Some("not json".into());
        let metadata = instance_metadata(raw, false).unwrap();
        assert_eq!(metadata.input, Payload::NotRequested);
        assert_eq!(metadata.output, Payload::NotRequested);
        assert_eq!(metadata.custom_status, Payload::NotRequested);
        assert_eq!(
            metadata.decode_output::<u32>().unwrap(),
            Payload::NotRequested
        );
    }

    #[test]
    fn malformed_requested_metadata_payloads_are_errors() {
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some("not json".into());
        assert!(matches!(
            instance_metadata(raw, true),
            Err(Error::Serialization(_))
        ));
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some(r#""string""#.into());
        let metadata = instance_metadata(raw, true).unwrap();
        assert!(matches!(
            metadata.decode_output::<u32>(),
            Err(Error::Serialization(_))
        ));
    }

    #[test]
    fn metadata_maps_dates_ids_tags_and_structured_failure() {
        let mut failure = TaskFailure::new("Outer", "message");
        failure.inner = Some(Box::new(TaskFailure::new("Inner", "cause")));
        failure
            .properties
            .insert("detail".into(), serde_json::json!([null, 2]));
        let time = DateTime::from_timestamp(1_800_000_000, 987_654_321).unwrap();
        let mut raw = state(RuntimeStatus::Failed);
        raw.execution_id = Some("execution-1".into());
        raw.parent_instance_id = Some("parent-1".into());
        raw.created_timestamp = Some(timestamp(time));
        raw.completed_timestamp = Some(timestamp(time));
        raw.failure_details = Some(failure.clone().into_proto());
        raw.tags.insert("test".into(), "value".into());
        let metadata = instance_metadata(raw, true).unwrap();
        assert_eq!(metadata.instance_id, id());
        assert_eq!(metadata.execution_id.unwrap().as_str(), "execution-1");
        assert_eq!(metadata.parent_instance_id.unwrap().as_str(), "parent-1");
        assert_eq!(metadata.created_at, Some(time));
        assert_eq!(metadata.completed_at, Some(time));
        assert_eq!(metadata.updated_at, None);
        assert_eq!(metadata.failure, Some(failure));
        assert_eq!(metadata.tags["test"], "value");
    }

    #[test]
    fn metadata_rejects_unknown_status_invalid_ids_and_timestamps() {
        let mut raw = state(RuntimeStatus::Running);
        raw.orchestration_status = 999;
        assert!(matches!(
            instance_metadata(raw, true),
            Err(Error::Protocol(_))
        ));
        let mut raw = state(RuntimeStatus::Running);
        raw.instance_id = "".into();
        assert!(matches!(
            instance_metadata(raw, true),
            Err(Error::Protocol(_))
        ));
        let mut raw = state(RuntimeStatus::Running);
        raw.execution_id = Some("bad\nid".into());
        assert!(matches!(
            instance_metadata(raw, true),
            Err(Error::Protocol(_))
        ));
        let mut raw = state(RuntimeStatus::Running);
        raw.created_timestamp = Some(prost_types::Timestamp {
            seconds: 0,
            nanos: -1,
        });
        assert!(matches!(
            instance_metadata(raw, true),
            Err(Error::Protocol(_))
        ));
    }

    #[test]
    fn get_distinguishes_missing_instances_and_malformed_responses() {
        assert_eq!(
            instance_response(proto::GetInstanceResponse::default(), &id(), true).unwrap(),
            None
        );
        assert!(matches!(
            instance_response(
                proto::GetInstanceResponse {
                    exists: true,
                    orchestration_state: None
                },
                &id(),
                true
            ),
            Err(Error::Protocol(_))
        ));
        assert!(matches!(
            instance_response(
                proto::GetInstanceResponse {
                    exists: false,
                    orchestration_state: Some(state(RuntimeStatus::Running)),
                },
                &id(),
                true
            ),
            Err(Error::Protocol(_))
        ));
        let mut other = state(RuntimeStatus::Running);
        other.instance_id = "wrong".into();
        assert!(matches!(
            instance_response(
                proto::GetInstanceResponse {
                    exists: true,
                    orchestration_state: Some(other)
                },
                &id(),
                true
            ),
            Err(Error::Protocol(_))
        ));
        assert!(matches!(
            required_instance_response(proto::GetInstanceResponse::default(), &id(), true),
            Err(Error::Rpc(status)) if status.code() == tonic::Code::NotFound
        ));
    }

    #[test]
    fn terminal_completion_decodes_only_the_output_type() {
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some("42".into());
        assert_eq!(
            terminal::<u32>(raw, true).unwrap(),
            Terminal::Completed {
                output: Payload::Present(42)
            }
        );
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some("null".into());
        assert_eq!(
            terminal::<Option<u32>>(raw, true).unwrap(),
            Terminal::Completed {
                output: Payload::Present(None)
            }
        );
        assert_eq!(
            terminal::<u32>(state(RuntimeStatus::Completed), true).unwrap(),
            Terminal::Completed {
                output: Payload::Absent
            }
        );
        assert_eq!(
            terminal::<u32>(state(RuntimeStatus::Completed), false).unwrap(),
            Terminal::Completed {
                output: Payload::NotRequested
            }
        );
    }

    #[test]
    fn all_non_success_terminal_states_remain_distinct() {
        let failure = TaskFailure::new("ApplicationError", "failure");
        let mut raw = state(RuntimeStatus::Failed);
        raw.failure_details = Some(failure.clone().into_proto());
        assert_eq!(
            terminal::<u32>(raw, true).unwrap(),
            Terminal::Failed {
                failure: failure.clone()
            }
        );
        let mut raw = state(RuntimeStatus::Canceled);
        raw.output = Some(r#""canceled by workflow""#.into());
        raw.failure_details = Some(failure.clone().into_proto());
        assert_eq!(
            terminal::<u32>(raw, true).unwrap(),
            Terminal::Canceled {
                output: Payload::Present(serde_json::json!("canceled by workflow")),
                failure: Some(failure)
            }
        );
        let mut raw = state(RuntimeStatus::Terminated);
        raw.output = Some(r#""operator reason""#.into());
        assert_eq!(
            terminal::<u32>(raw, true).unwrap(),
            Terminal::Terminated {
                output: Payload::Present(serde_json::json!("operator reason")),
                failure: None
            }
        );
    }

    #[test]
    fn waits_reject_incomplete_failed_and_nonterminal_responses() {
        for status in [
            RuntimeStatus::Running,
            RuntimeStatus::Pending,
            RuntimeStatus::ContinuedAsNew,
            RuntimeStatus::Suspended,
            RuntimeStatus::Failed,
        ] {
            assert!(matches!(
                terminal::<Value>(state(status), true),
                Err(Error::Protocol(_))
            ));
        }
    }

    #[test]
    fn typed_wait_decodes_directly_without_a_lossy_json_value_intermediate() {
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some(u128::MAX.to_string());
        raw.input = Some("unrelated legacy input".into());
        assert_eq!(
            terminal::<u128>(raw, true).unwrap(),
            Terminal::Completed {
                output: Payload::Present(u128::MAX)
            }
        );
    }

    #[test]
    fn failure_outcomes_do_not_depend_on_parsing_legacy_output_text() {
        let failure = TaskFailure::new("LegacyFailure", "failure details");
        let mut raw = state(RuntimeStatus::Failed);
        raw.output = Some("unserialized diagnostic text".into());
        raw.failure_details = Some(failure.clone().into_proto());
        assert_eq!(
            terminal::<u32>(raw, true).unwrap(),
            Terminal::Failed { failure }
        );
        let mut raw = state(RuntimeStatus::Completed);
        raw.output = Some("42".into());
        raw.failure_details = Some(TaskFailure::new("Conflict", "failure").into_proto());
        assert!(matches!(
            terminal::<u32>(raw, true),
            Err(Error::Protocol(_))
        ));
    }

    #[test]
    fn query_preserves_filters_dates_and_opaque_continuations() {
        let from = DateTime::from_timestamp(1_700_000_000, 123).unwrap();
        let to = DateTime::from_timestamp(1_800_000_000, 456).unwrap();
        let token = " opaque:/+=cursor ";
        let query = instance_query(&QueryOptions {
            statuses: vec![RuntimeStatus::Running, RuntimeStatus::Suspended],
            created_from: Some(from),
            created_to: Some(to),
            task_hubs: vec!["test-hub".into()],
            instance_id_prefix: Some("test-".into()),
            include_payloads: true,
            page_size: 37,
            continuation: Some(token.into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(query.runtime_status, vec![0, 7]);
        assert_eq!(datetime(query.created_time_from.unwrap()).unwrap(), from);
        assert_eq!(datetime(query.created_time_to.unwrap()).unwrap(), to);
        assert_eq!(query.task_hub_names, vec!["test-hub"]);
        assert_eq!(query.instance_id_prefix.as_deref(), Some("test-"));
        assert!(query.fetch_inputs_and_outputs);
        assert_eq!(query.max_instance_count, 37);
        assert_eq!(query.continuation_token.as_deref(), Some(token));
        assert_eq!(
            response_continuation(Some(token.into())).unwrap(),
            Some(token.into())
        );
    }

    #[test]
    fn query_rejects_invalid_filters_before_rpc() {
        for size in [0, i32::MAX as u32 + 1, u32::MAX] {
            assert!(
                instance_query(&QueryOptions {
                    page_size: size,
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                entity_query(&EntityQueryOptions {
                    page_size: size,
                    ..Default::default()
                })
                .is_err()
            );
        }
        for token in ["", " ", "cursor\n", "\0"] {
            assert!(
                instance_query(&QueryOptions {
                    continuation: Some(token.into()),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                entity_query(&EntityQueryOptions {
                    continuation: Some(token.into()),
                    ..Default::default()
                })
                .is_err()
            );
        }
        for name in ["", " ", "prefix\n"] {
            assert!(
                instance_query(&QueryOptions {
                    instance_id_prefix: Some(name.into()),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                instance_query(&QueryOptions {
                    task_hubs: vec![name.into()],
                    ..Default::default()
                })
                .is_err()
            );
        }
    }

    #[test]
    fn range_validation_covers_unbounded_equal_reversed_and_invalid_dates() {
        let first = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let second = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        for (from, to) in [
            (None, None),
            (Some(first), None),
            (None, Some(first)),
            (Some(first), Some(first)),
            (Some(first), Some(second)),
        ] {
            assert!(validate_range(from, to).is_ok());
        }
        assert!(validate_range(Some(second), Some(first)).is_err());
        for seconds in [-62_135_596_801, 253_402_300_800] {
            assert!(matches!(
                validate_range(DateTime::from_timestamp(seconds, 0), None),
                Err(Error::InvalidArgument(_))
            ));
        }
        for seconds in [-62_135_596_800, 253_402_300_799] {
            assert!(validate_optional_date(DateTime::from_timestamp(seconds, 999_999_999)).is_ok());
        }
    }

    #[test]
    fn empty_response_continuations_end_pagination_but_invalid_tokens_fail() {
        assert_eq!(response_continuation(None).unwrap(), None);
        assert_eq!(response_continuation(Some("".into())).unwrap(), None);
        assert!(matches!(
            response_continuation(Some(" ".into())),
            Err(Error::Protocol(_))
        ));
        assert!(matches!(
            response_continuation(Some("bad\n".into())),
            Err(Error::Protocol(_))
        ));
    }

    #[test]
    fn purge_filter_preserves_fractional_budget_and_validates_it() {
        let from = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let filter = purge_filter(
            PurgeFilter {
                created_from: Some(from),
                statuses: vec![RuntimeStatus::Completed],
                timeout: Some(Duration::new(2, 123_456_789)),
                ..Default::default()
            },
            RPC_TIMEOUT,
        )
        .unwrap();
        assert_eq!(filter.created_time_from, Some(timestamp(from)));
        assert_eq!(filter.runtime_status, vec![1]);
        assert_eq!(
            filter.timeout,
            Some(prost_types::Duration {
                seconds: 2,
                nanos: 123_456_789
            })
        );
        for timeout in [
            Duration::ZERO,
            RPC_TIMEOUT,
            RPC_TIMEOUT + Duration::from_secs(1),
        ] {
            assert!(
                purge_filter(
                    PurgeFilter {
                        timeout: Some(timeout),
                        ..Default::default()
                    },
                    RPC_TIMEOUT
                )
                .is_err()
            );
        }
    }

    #[test]
    fn purge_batch_enforces_the_protocol_limit() {
        assert!(instance_batch(&[]).is_err());
        assert_eq!(
            instance_batch(&[id()]).unwrap().instance_ids,
            vec!["instance-1"]
        );
        let ids = (0..501)
            .map(|i| InstanceId::new(format!("instance-{i}")).unwrap())
            .collect::<Vec<_>>();
        assert!(instance_batch(&ids[..500]).is_ok());
        assert!(instance_batch(&ids).is_err());
    }

    #[test]
    fn entity_query_maps_every_filter() {
        let date = DateTime::from_timestamp(1_700_000_000, 123).unwrap();
        let query = entity_query(&EntityQueryOptions {
            instance_id_prefix: Some("@counter@".into()),
            modified_from: Some(date),
            modified_to: Some(date),
            include_state: true,
            include_transient: true,
            page_size: 17,
            continuation: Some("opaque-token".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(query.instance_id_starts_with.as_deref(), Some("@counter@"));
        assert_eq!(query.last_modified_from, Some(timestamp(date)));
        assert_eq!(query.last_modified_to, Some(timestamp(date)));
        assert!(query.include_state);
        assert!(query.include_transient);
        assert_eq!(query.page_size, Some(17));
        assert_eq!(query.continuation_token.as_deref(), Some("opaque-token"));
    }

    #[test]
    fn entity_metadata_preserves_identity_state_presence_and_locks() {
        let date = DateTime::from_timestamp(1_700_000_000, 123).unwrap();
        let raw = proto::EntityMetadata {
            instance_id: "@counter@key@with@delimiters".into(),
            serialized_state: Some("null".into()),
            last_modified_time: Some(timestamp(date)),
            backlog_queue_size: 2,
            locked_by: Some("instance-1".into()),
        };
        let metadata = entity_metadata::<Option<u32>>(raw.clone(), true).unwrap();
        assert_eq!(metadata.id.name(), "counter");
        assert_eq!(metadata.id.key(), "key@with@delimiters");
        assert_eq!(metadata.last_modified, Some(date));
        assert_eq!(metadata.backlog_queue_size, 2);
        assert_eq!(metadata.locked_by, Some(id()));
        assert_eq!(metadata.state, Payload::Present(None));
        assert_eq!(
            entity_metadata::<u32>(raw.clone(), false).unwrap().state,
            Payload::NotRequested
        );
        assert!(entity_metadata::<u32>(raw.clone(), true).is_err());
        assert_eq!(
            entity_metadata::<u32>(
                proto::EntityMetadata {
                    serialized_state: None,
                    ..raw
                },
                true
            )
            .unwrap()
            .state,
            Payload::Absent
        );
    }

    #[test]
    fn entity_metadata_rejects_invalid_identity_and_negative_counts() {
        for raw in [
            proto::EntityMetadata {
                instance_id: "not-an-entity".into(),
                ..Default::default()
            },
            proto::EntityMetadata {
                instance_id: "@counter@key".into(),
                backlog_queue_size: -1,
                ..Default::default()
            },
            proto::EntityMetadata {
                instance_id: "@counter@key".into(),
                locked_by: Some("".into()),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                entity_metadata::<Value>(raw, true),
                Err(Error::Protocol(_))
            ));
        }
        assert!(count(-1, "test count").is_err());
        assert_eq!(count(0, "test count").unwrap(), 0);
    }

    #[test]
    fn outgoing_payloads_preserve_absent_and_json_null() {
        assert_eq!(encode_payload::<Value>(Payload::Absent).unwrap(), None);
        assert_eq!(
            encode_payload(Payload::Present(Value::Null)).unwrap(),
            Some("null".into())
        );
        assert!(matches!(
            encode_payload::<Value>(Payload::NotRequested),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn finite_timeout_boundaries_are_validated() {
        assert!(validate_timeout(Duration::ZERO).is_err());
        assert!(validate_timeout(Duration::from_nanos(1)).is_ok());
        assert!(validate_timeout(MAX_TIMEOUT).is_ok());
        assert!(validate_timeout(MAX_TIMEOUT + Duration::from_nanos(1)).is_err());
        assert!(validate_timeout(Duration::MAX).is_err());
    }

    #[test]
    fn rpc_errors_do_not_become_workflow_outcomes_or_success() {
        let expired = Status::from_error(Box::new(tonic::TimeoutExpired(())));
        assert_eq!(expired.code(), tonic::Code::Cancelled);
        assert!(matches!(rpc_error(expired), Error::Timeout));
        assert!(matches!(
            rpc_error(Status::deadline_exceeded("deadline")),
            Error::Timeout
        ));
        assert!(matches!(
            rpc_error(Status::cancelled("canceled")),
            Error::Canceled
        ));
        assert!(matches!(
            rpc_error(Status::unimplemented("restart not supported")),
            Error::Unsupported(message) if message == "restart not supported"
        ));
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::NotFound,
            tonic::Code::PermissionDenied,
            tonic::Code::FailedPrecondition,
            tonic::Code::AlreadyExists,
        ] {
            assert!(
                matches!(rpc_error(Status::new(code, "message")), Error::Rpc(status) if status.code() == code)
            );
        }
    }

    #[tokio::test]
    async fn canceled_wait_does_not_poll_the_request() {
        let token = CancellationToken::new();
        token.cancel();
        let mut polled = false;
        let result: Result<()> = cancelable(Some(&token), async {
            polled = true;
            Ok(())
        })
        .await;
        assert!(matches!(result, Err(Error::Canceled)));
        assert!(!polled);
    }

    #[tokio::test]
    async fn waiting_can_be_canceled_after_it_starts() {
        let token = CancellationToken::new();
        let cancel = async {
            tokio::task::yield_now().await;
            token.cancel();
        };
        let wait = cancelable(Some(&token), std::future::pending::<Result<()>>());
        let (result, ()) = tokio::join!(wait, cancel);
        assert!(matches!(result, Err(Error::Canceled)));
        assert_eq!(cancelable(None, async { Ok(42) }).await.unwrap(), 42);
    }

    #[tokio::test]
    async fn elapsed_deadline_is_not_a_terminal_workflow_state() {
        let result = with_deadline(
            Duration::from_millis(1),
            std::future::pending::<Result<Terminal<u32>>>(),
        )
        .await;
        assert!(matches!(result, Err(Error::Timeout)));
    }

    #[tokio::test]
    async fn invalid_deadline_rejects_the_operation_before_polling() {
        let mut polled = false;
        let result = with_deadline(Duration::ZERO, async {
            polled = true;
            Ok(())
        })
        .await;
        assert!(matches!(result, Err(Error::InvalidArgument(_))));
        assert!(!polled);
    }
}
