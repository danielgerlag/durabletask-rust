//! Async entities that save state and outgoing actions for successful operations.
//!
//! Entity handlers may perform I/O and may receive the same operation again.
//! A failed operation's state changes and queued actions are discarded, but
//! external I/O cannot be undone. Use the operation's request ID to identify
//! repeated work and avoid applying the same external change twice.

use std::{panic::AssertUnwindSafe, sync::Arc};

use chrono::{DateTime, Utc};
use futures::{FutureExt, future::BoxFuture};
use prost::Message;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    EntityId, Error, ExecutionId, Instance, InstanceId, OrchestrationRef, Result, TaskFailure,
    proto,
    types::{datetime, timestamp, validate_name},
};

pub use crate::orchestration::EntitySignalOptions;

/// An entity whose operations run one at a time within each batch.
#[async_trait::async_trait]
pub trait Entity: Send + Sync + 'static {
    /// Saved state. No state is different from a state containing JSON null.
    type State: Serialize + DeserializeOwned + Send + 'static;

    /// Runs one operation. Saving its changes requires successful execution and serialization.
    async fn dispatch(&self, context: &mut EntityContext<Self::State>) -> Result<Value>;
}

/// Options for an orchestration started by an entity operation.
#[derive(Clone, Debug, Default)]
pub struct EntityStartOptions {
    /// Defaults to an ID derived from the request ID and the action's position in the operation.
    pub instance_id: Option<InstanceId>,
    /// Waits until this UTC time before starting the orchestration.
    pub scheduled_start: Option<DateTime<Utc>>,
}

/// The state and outgoing actions being prepared by one operation.
pub struct EntityContext<S> {
    pub entity_id: EntityId,
    pub operation: String,
    /// Stays the same if the operation is delivered again.
    /// Use it to identify repeated external calls.
    pub request_id: Uuid,
    pub execution_id: Option<ExecutionId>,
    pub cancellation: CancellationToken,
    input: Option<String>,
    state: Option<S>,
    actions: Vec<proto::OperationAction>,
    trace_context: Option<proto::TraceContext>,
}

impl<S> EntityContext<S> {
    /// Deserializes the operation input, treating an absent input as JSON null.
    pub fn input<I: DeserializeOwned>(&self) -> Result<I> {
        Ok(serde_json::from_str(
            self.input.as_deref().unwrap_or("null"),
        )?)
    }

    /// Returns the working state, or `None` if the entity has no state.
    pub fn state(&self) -> Option<&S> {
        self.state.as_ref()
    }

    /// Returns mutable state, or `None` without creating state.
    pub fn state_mut(&mut self) -> Option<&mut S> {
        self.state.as_mut()
    }

    /// Replaces the working state. A failed operation does not save this change.
    pub fn set_state(&mut self, state: S) {
        self.state = Some(state);
    }

    /// Removes the working state. A failed operation does not save this deletion.
    pub fn delete_state(&mut self) {
        self.state = None;
    }

    /// Queues a signal to send only if this operation succeeds.
    pub fn signal_entity<I: Serialize>(
        &mut self,
        id: &EntityId,
        operation: &str,
        input: I,
        options: EntitySignalOptions,
    ) -> Result<()> {
        validate_name(operation)?;
        let scheduled_time = scheduled_timestamp(options.scheduled_time)?;
        let input = Some(serde_json::to_string(&input)?);
        let action_id = self.next_action_id()?;
        self.actions.push(proto::OperationAction {
            id: action_id,
            operation_action_type: Some(proto::operation_action::OperationActionType::SendSignal(
                proto::SendSignalAction {
                    instance_id: id.to_string(),
                    name: operation.to_owned(),
                    input,
                    scheduled_time,
                    request_time: Some(timestamp(Utc::now())),
                    parent_trace_context: self.trace_context.clone(),
                },
            )),
        });
        Ok(())
    }

    /// Queues an orchestration start and returns its handle without waiting.
    /// The orchestration starts only if this operation succeeds.
    ///
    /// Default IDs stay the same if the operation is delivered again, even in a
    /// different batch, when it produces the same actions in the same order.
    pub fn start_orchestration<I: Serialize, O>(
        &mut self,
        reference: &OrchestrationRef<I, O>,
        input: I,
        options: EntityStartOptions,
    ) -> Result<Instance<O>> {
        let scheduled_time = scheduled_timestamp(options.scheduled_start)?;
        let input = Some(serde_json::to_string(&input)?);
        let action_id = self.next_action_id()?;
        let instance_id = match options.instance_id {
            Some(id) => id,
            None => InstanceId::new(
                Uuid::new_v5(&self.request_id, &action_id.to_be_bytes()).to_string(),
            )?,
        };
        self.actions.push(proto::OperationAction {
            id: action_id,
            operation_action_type: Some(
                proto::operation_action::OperationActionType::StartNewOrchestration(
                    proto::StartNewOrchestrationAction {
                        instance_id: instance_id.as_str().to_owned(),
                        name: reference.key().name().to_owned(),
                        version: (!reference.key().version().is_empty())
                            .then(|| reference.key().version().to_owned()),
                        input,
                        scheduled_time,
                        request_time: Some(timestamp(Utc::now())),
                        parent_trace_context: self.trace_context.clone(),
                    },
                ),
            ),
        });
        Ok(Instance::new(instance_id))
    }

    fn next_action_id(&self) -> Result<i32> {
        i32::try_from(self.actions.len())
            .map_err(|_| Error::InvalidArgument("too many entity actions".into()))
    }
}

pub(crate) enum Request {
    V1(proto::EntityBatchRequest),
    V2(proto::EntityRequest),
}

pub(crate) type EntityHandler = Arc<
    dyn Fn(
            Request,
            CancellationToken,
            String,
            usize,
        ) -> BoxFuture<'static, Result<proto::EntityBatchResult>>
        + Send
        + Sync,
>;

pub(crate) fn handler<E: Entity>(entity: E) -> EntityHandler {
    let entity = Arc::new(entity);
    Arc::new(
        move |request, cancellation, completion_token, max_completion_bytes| {
            let entity = entity.clone();
            Box::pin(async move {
                execute(
                    entity.as_ref(),
                    request,
                    cancellation,
                    completion_token,
                    max_completion_bytes,
                )
                .await
            })
        },
    )
}

struct Operation {
    name: String,
    request_id: Uuid,
    input: Option<String>,
    trace_context: Option<proto::TraceContext>,
}

impl Operation {
    fn new(
        name: String,
        request_id: &str,
        input: Option<String>,
        trace_context: Option<proto::TraceContext>,
    ) -> Result<Self> {
        validate_name(&name).map_err(protocol_error)?;
        let request_id = Uuid::parse_str(request_id)
            .map_err(|error| Error::Protocol(format!("invalid entity request ID: {error}")))?;
        Ok(Self {
            name,
            request_id,
            input,
            trace_context,
        })
    }
}

struct Batch {
    entity_id: EntityId,
    execution_id: Option<ExecutionId>,
    state: Option<String>,
    operations: Vec<Operation>,
    operation_infos: Vec<proto::OperationInfo>,
}

impl Batch {
    fn parse(request: Request) -> Result<Self> {
        match request {
            Request::V1(request) => Ok(Self {
                entity_id: EntityId::from_wire(&request.instance_id).map_err(protocol_error)?,
                execution_id: None,
                state: request.entity_state,
                operations: request
                    .operations
                    .into_iter()
                    .map(|operation| {
                        Operation::new(
                            operation.operation,
                            &operation.request_id,
                            operation.input,
                            operation.trace_context,
                        )
                    })
                    .collect::<Result<_>>()?,
                operation_infos: Vec::new(),
            }),
            Request::V2(request) => {
                let entity_id =
                    EntityId::from_wire(&request.instance_id).map_err(protocol_error)?;
                let execution_id = (!request.execution_id.is_empty())
                    .then(|| ExecutionId::new(request.execution_id))
                    .transpose()
                    .map_err(protocol_error)?;
                let mut operations = Vec::with_capacity(request.operation_requests.len());
                let mut operation_infos = Vec::with_capacity(request.operation_requests.len());
                for event in request.operation_requests {
                    event.timestamp.map(datetime).transpose()?;
                    let (request_id, name, input, scheduled_time, target, destination) = match event
                        .event_type
                    {
                        Some(proto::history_event::EventType::EntityOperationSignaled(
                            operation,
                        )) => (
                            operation.request_id,
                            operation.operation,
                            operation.input,
                            operation.scheduled_time,
                            operation.target_instance_id,
                            None,
                        ),
                        Some(proto::history_event::EventType::EntityOperationCalled(operation)) => {
                            let parent = operation.parent_instance_id.ok_or_else(|| {
                                Error::Protocol("entity call has no parent instance ID".into())
                            })?;
                            InstanceId::new(parent.clone()).map_err(protocol_error)?;
                            operation
                                .parent_execution_id
                                .as_ref()
                                .map(|id| ExecutionId::new(id.clone()))
                                .transpose()
                                .map_err(protocol_error)?;
                            (
                                operation.request_id,
                                operation.operation,
                                operation.input,
                                operation.scheduled_time,
                                operation.target_instance_id,
                                Some(proto::OrchestrationInstance {
                                    instance_id: parent,
                                    execution_id: operation.parent_execution_id,
                                }),
                            )
                        }
                        _ => {
                            return Err(Error::Protocol(
                                "entity batch contains a non-operation event".into(),
                            ));
                        }
                    };
                    scheduled_time.map(datetime).transpose()?;
                    if let Some(target) = target
                        && EntityId::from_wire(&target).map_err(protocol_error)? != entity_id
                    {
                        return Err(Error::Protocol(
                            "entity operation target does not match batch identity".into(),
                        ));
                    }
                    operations.push(Operation::new(name, &request_id, input, None)?);
                    operation_infos.push(proto::OperationInfo {
                        request_id,
                        response_destination: destination,
                    });
                }
                Ok(Self {
                    entity_id,
                    execution_id,
                    state: request.entity_state,
                    operations,
                    operation_infos,
                })
            }
        }
    }
}

async fn execute<E: Entity>(
    entity: &E,
    request: Request,
    cancellation: CancellationToken,
    completion_token: String,
    max_completion_bytes: usize,
) -> Result<proto::EntityBatchResult> {
    let batch = Batch::parse(request)?;
    if cancellation.is_cancelled() {
        return Err(Error::Canceled);
    }
    let size_failure = proto::OperationResult {
        result_type: Some(proto::operation_result::ResultType::Failure(
            proto::OperationResultFailure {
                failure_details: Some(
                    TaskFailure::new(
                        "EntityResponseTooLarge",
                        "reduce entity state, operation output, or outgoing action size",
                    )
                    .non_retriable()
                    .into_proto(),
                ),
                ..Default::default()
            },
        )),
    };
    // Reserve a deliverable failure for every remaining operation before committing any changes.
    let mut result = proto::EntityBatchResult {
        results: vec![size_failure.clone(); batch.operations.len()],
        entity_state: batch.state,
        operation_infos: batch.operation_infos,
        completion_token,
        ..Default::default()
    };
    if result.encoded_len() > max_completion_bytes {
        return Err(Error::Unsupported(
            "existing entity state and batch metadata exceed the completion limit; increase max_completion_bytes"
                .into(),
        ));
    }
    let mut initial_state = match std::panic::catch_unwind(AssertUnwindSafe(|| {
        decode_state::<E::State>(result.entity_state.as_deref())
    })) {
        Ok(Ok(state)) => state,
        Ok(Err(error)) => {
            return Ok(batch_failure(
                TaskFailure::from(error),
                result.completion_token,
            ));
        }
        Err(panic) => return Ok(batch_failure(panic_failure(panic), result.completion_token)),
    };
    for (index, operation) in batch.operations.into_iter().enumerate() {
        if cancellation.is_cancelled() {
            return Err(Error::Canceled);
        }
        let start_time = timestamp(Utc::now());
        let outcome = AssertUnwindSafe(async {
            let state = if index == 0 {
                initial_state.take()
            } else {
                decode_state(result.entity_state.as_deref())?
            };
            let mut context = EntityContext {
                entity_id: batch.entity_id.clone(),
                operation: operation.name,
                request_id: operation.request_id,
                execution_id: batch.execution_id.clone(),
                cancellation: cancellation.clone(),
                input: operation.input,
                state,
                actions: Vec::new(),
                trace_context: operation.trace_context,
            };
            let output = entity.dispatch(&mut context).await?;
            let state = context
                .state
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let output = serde_json::to_string(&output)?;
            for (offset, action) in context.actions.iter_mut().enumerate() {
                action.id = result
                    .actions
                    .len()
                    .checked_add(offset)
                    .and_then(|id| i32::try_from(id).ok())
                    .ok_or_else(|| Error::InvalidArgument("too many entity actions".into()))?;
            }
            Ok::<_, Error>((state, output, context.actions))
        })
        .catch_unwind()
        .await;
        let end_time = timestamp(Utc::now());
        if cancellation.is_cancelled() {
            return Err(Error::Canceled);
        }
        let previous_state = result.entity_state.clone();
        let previous_action_count = result.actions.len();
        let outcome = match outcome {
            Ok(outcome) => outcome.map_err(TaskFailure::from),
            Err(panic) => Err(panic_failure(panic)),
        };
        let outcome = match outcome {
            Ok((state, output, actions)) => {
                result.entity_state = state;
                result.actions.extend(actions);
                proto::operation_result::ResultType::Success(proto::OperationResultSuccess {
                    result: Some(output),
                    start_time_utc: Some(start_time),
                    end_time_utc: Some(end_time),
                })
            }
            Err(failure) => {
                proto::operation_result::ResultType::Failure(proto::OperationResultFailure {
                    failure_details: Some(failure.into_proto()),
                    start_time_utc: Some(start_time),
                    end_time_utc: Some(end_time),
                })
            }
        };
        result.results[index] = proto::OperationResult {
            result_type: Some(outcome),
        };
        if result.encoded_len() > max_completion_bytes {
            result.entity_state = previous_state;
            result.actions.truncate(previous_action_count);
            result.results[index] = size_failure.clone();
        }
    }
    Ok(result)
}

fn decode_state<S: DeserializeOwned>(state: Option<&str>) -> Result<Option<S>> {
    state
        .map(serde_json::from_str)
        .transpose()
        .map_err(Into::into)
}

fn batch_failure(failure: TaskFailure, completion_token: String) -> proto::EntityBatchResult {
    proto::EntityBatchResult {
        failure_details: Some(failure.into_proto()),
        completion_token,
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

fn protocol_error(error: Error) -> Error {
    match error {
        Error::Protocol(_) => error,
        other => Error::Protocol(other.to_string()),
    }
}

fn scheduled_timestamp(value: Option<DateTime<Utc>>) -> Result<Option<prost_types::Timestamp>> {
    value
        .map(|value| {
            let value = timestamp(value);
            datetime(value).map_err(|_| {
                Error::InvalidArgument("date must be within years 0001 through 9999".into())
            })?;
            Ok(value)
        })
        .transpose()
}

#[cfg(test)]
mod tests;
