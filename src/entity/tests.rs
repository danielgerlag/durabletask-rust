use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use chrono::TimeZone;
use serde::{Deserialize, Serializer};
use serde_json::json;

use super::*;
use proto::{
    history_event::EventType, operation_action::OperationActionType, operation_result::ResultType,
};

fn request_id(index: u128) -> String {
    Uuid::from_u128(index).to_string()
}

fn operation(name: &str, input: Option<Value>, id: u128) -> proto::OperationRequest {
    proto::OperationRequest {
        operation: name.to_owned(),
        request_id: request_id(id),
        input: input.map(|value| value.to_string()),
        ..Default::default()
    }
}

fn signal(operation: proto::OperationRequest) -> proto::HistoryEvent {
    proto::HistoryEvent {
        event_type: Some(EventType::EntityOperationSignaled(
            proto::EntityOperationSignaledEvent {
                request_id: operation.request_id,
                operation: operation.operation,
                input: operation.input,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn call(operation: proto::OperationRequest) -> proto::HistoryEvent {
    proto::HistoryEvent {
        event_type: Some(EventType::EntityOperationCalled(
            proto::EntityOperationCalledEvent {
                request_id: operation.request_id,
                operation: operation.operation,
                input: operation.input,
                parent_instance_id: Some("caller".into()),
                parent_execution_id: Some("caller-execution".into()),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn v1(state: Option<&str>, operations: Vec<proto::OperationRequest>) -> Request {
    Request::V1(proto::EntityBatchRequest {
        instance_id: "@Counter@a@b".into(),
        entity_state: state.map(str::to_owned),
        operations,
        ..Default::default()
    })
}

fn v2(state: Option<&str>, events: Vec<proto::HistoryEvent>) -> Request {
    Request::V2(proto::EntityRequest {
        instance_id: "@counter@a@b".into(),
        execution_id: "entity-execution".into(),
        entity_state: state.map(str::to_owned),
        operation_requests: events,
    })
}

async fn run<E: Entity>(entity: E, request: Request) -> proto::EntityBatchResult {
    handler(entity)(
        request,
        CancellationToken::new(),
        String::new(),
        4 * 1024 * 1024,
    )
    .await
    .unwrap()
}

fn output(result: &proto::EntityBatchResult, index: usize) -> Value {
    match result.results[index].result_type.as_ref().unwrap() {
        ResultType::Success(success) => {
            serde_json::from_str(success.result.as_deref().unwrap()).unwrap()
        }
        ResultType::Failure(failure) => panic!("unexpected failure: {failure:?}"),
    }
}

fn failure(result: &proto::EntityBatchResult, index: usize) -> &proto::TaskFailureDetails {
    match result.results[index].result_type.as_ref().unwrap() {
        ResultType::Failure(failure) => failure.failure_details.as_ref().unwrap(),
        ResultType::Success(success) => panic!("unexpected success: {success:?}"),
    }
}

fn schedule() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 6, 15, 12, 30, 45).unwrap()
}

fn stage_actions<S>(context: &mut EntityContext<S>) -> Result<Vec<String>> {
    context.signal_entity(
        &EntityId::new("Mailbox", "destination")?,
        "deliver",
        json!({"message": "hello"}),
        EntitySignalOptions {
            scheduled_time: Some(schedule()),
        },
    )?;
    let child = OrchestrationRef::<Value, Value>::new("Child")?.with_version("2")?;
    let first = context.start_orchestration(
        &child,
        json!({"order": 1}),
        EntityStartOptions {
            scheduled_start: Some(schedule()),
            ..Default::default()
        },
    )?;
    let second =
        context.start_orchestration(&child, json!({"order": 2}), EntityStartOptions::default())?;
    Ok(vec![
        first.id().as_str().to_owned(),
        second.id().as_str().to_owned(),
    ])
}

#[derive(Default)]
struct ValueEntity {
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Entity for ValueEntity {
    type State = Value;

    async fn dispatch(&self, context: &mut EntityContext<Value>) -> Result<Value> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match context.operation.as_str() {
            "set" => context.set_state(context.input()?),
            "delete" => context.delete_state(),
            "get" => {}
            "exists" => return Ok(json!(context.state().is_some())),
            "input" => return context.input(),
            "inspect" => {
                return Ok(json!({
                    "entity": context.entity_id.to_string(),
                    "operation": context.operation,
                    "request": context.request_id,
                    "execution": context.execution_id.as_ref().map(ExecutionId::as_str),
                    "canceled": context.cancellation.is_cancelled(),
                }));
            }
            "mutate" => {
                let value = context.state_mut().expect("existing state");
                *value = json!(value.as_i64().unwrap() + 1);
            }
            "actions" => return Ok(json!(stage_actions(context)?)),
            "large-output" | "large-state" | "large-action" | "large-failure" => {
                let payload = context.input::<String>()?;
                context.set_state(json!("uncommitted"));
                stage_actions(context)?;
                match context.operation.as_str() {
                    "large-output" => return Ok(json!(payload)),
                    "large-state" => context.set_state(json!(payload)),
                    "large-action" => context.signal_entity(
                        &EntityId::new("Mailbox", "destination")?,
                        "deliver",
                        payload,
                        EntitySignalOptions::default(),
                    )?,
                    "large-failure" => return Err(TaskFailure::new("LargeFailure", payload).into()),
                    _ => unreachable!(),
                }
                return Ok(Value::Null);
            }
            "fail" | "actions-fail" => {
                context.set_state(json!("uncommitted"));
                stage_actions(context)?;
                return Err(TaskFailure::new("Rejected", "operation rejected").into());
            }
            "delete-fail" => {
                context.delete_state();
                return Err(Error::InvalidArgument("cannot delete".into()));
            }
            "panic" => {
                context.set_state(json!("uncommitted"));
                stage_actions(context)?;
                panic!("dispatch panic");
            }
            "panic-after-await" => {
                tokio::task::yield_now().await;
                context.delete_state();
                panic!("poll panic");
            }
            "panic-non-string" => std::panic::panic_any(17_u8),
            "cancel" => {
                context.cancellation.cancel();
                return Err(Error::Canceled);
            }
            "cancel-but-return-success" => context.cancellation.cancel(),
            "canceled-error" => return Err(Error::Canceled),
            "wait" | "wait-fail" => {
                tokio::time::sleep(Duration::from_millis(2)).await;
                if context.operation == "wait-fail" {
                    return Err(Error::InvalidArgument("delayed failure".into()));
                }
            }
            _ => return Err(Error::Unsupported(context.operation.clone())),
        }
        Ok(context.state().cloned().unwrap_or(Value::Null))
    }
}

#[tokio::test]
async fn entity_response_limits_rollback_state_and_actions_and_preserve_routing() {
    for legacy in [true, false] {
        for name in [
            "large-output",
            "large-state",
            "large-action",
            "large-failure",
        ] {
            let operations = vec![
                operation("actions", None, 1),
                operation(name, Some(json!("x".repeat(8192))), 2),
                operation("get", None, 3),
            ];
            let request = if legacy {
                v1(Some("7"), operations)
            } else {
                v2(Some("7"), operations.into_iter().map(call).collect())
            };
            let result = handler(ValueEntity::default())(
                request,
                CancellationToken::new(),
                "completion-token".into(),
                4096,
            )
            .await
            .unwrap();
            assert!(result.encoded_len() <= 4096);
            assert!(result.failure_details.is_none());
            assert_eq!(result.completion_token, "completion-token");
            assert_eq!(result.results.len(), 3);
            assert!(output(&result, 0).is_array());
            assert_eq!(failure(&result, 1).error_type, "EntityResponseTooLarge");
            assert!(failure(&result, 1).is_non_retriable);
            assert_eq!(output(&result, 2), json!(7));
            assert_eq!(result.entity_state.as_deref(), Some("7"));
            assert_eq!(result.actions.len(), 3);
            if legacy {
                assert!(result.operation_infos.is_empty());
            } else {
                assert_eq!(result.operation_infos.len(), 3);
                for (index, info) in result.operation_infos.iter().enumerate() {
                    assert_eq!(info.request_id, request_id(index as u128 + 1));
                    let destination = info.response_destination.as_ref().unwrap();
                    assert_eq!(destination.instance_id, "caller");
                    assert_eq!(
                        destination.execution_id.as_deref(),
                        Some("caller-execution")
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn entity_response_limits_reserve_space_for_later_failures_and_the_token() {
    let operations = (1..=10)
        .map(|id| operation("input", Some(json!("x".repeat(300))), id))
        .collect();
    let result = handler(ValueEntity::default())(
        v1(Some("7"), operations),
        CancellationToken::new(),
        "token".repeat(50),
        2048,
    )
    .await
    .unwrap();
    assert!(result.encoded_len() <= 2048);
    assert_eq!(result.results.len(), 10);
    let successes = result
        .results
        .iter()
        .filter(|result| matches!(result.result_type, Some(ResultType::Success(_))))
        .count();
    assert!(successes > 0 && successes < 10);
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    for index in successes..10 {
        assert_eq!(failure(&result, index).error_type, "EntityResponseTooLarge");
    }
}

#[tokio::test]
async fn entity_response_limits_reject_undeliverable_existing_state_before_dispatch() {
    let entity = ValueEntity::default();
    let calls = entity.calls.clone();
    let state = json!("x".repeat(8192)).to_string();
    let result = handler(entity)(
        v2(Some(&state), vec![call(operation("get", None, 1))]),
        CancellationToken::new(),
        "token".into(),
        4096,
    )
    .await;
    assert!(matches!(result, Err(Error::Unsupported(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn entity_commits_successes_and_rolls_back_failed_operations_in_both_protocols() {
    for legacy in [true, false] {
        let operations = vec![
            operation("set", Some(json!(5)), 1),
            operation("mutate", None, 2),
            operation("fail", None, 3),
            operation("get", None, 4),
            operation("mutate", None, 5),
        ];
        let request = if legacy {
            v1(Some("1"), operations)
        } else {
            v2(Some("1"), operations.into_iter().map(call).collect())
        };
        let result = run(ValueEntity::default(), request).await;
        assert_eq!(result.results.len(), 5);
        assert_eq!(output(&result, 0), json!(5));
        assert_eq!(output(&result, 1), json!(6));
        assert_eq!(failure(&result, 2).error_type, "Rejected");
        assert_eq!(output(&result, 3), json!(6));
        assert_eq!(output(&result, 4), json!(7));
        assert_eq!(result.entity_state.as_deref(), Some("7"));
        assert!(result.actions.is_empty());
        assert!(result.failure_details.is_none());
        assert!(!result.requires_state);
    }
}

#[tokio::test]
async fn entity_absence_json_null_and_deletion_are_distinct() {
    let result = run(
        ValueEntity::default(),
        v1(
            None,
            vec![
                operation("exists", None, 1),
                operation("set", Some(Value::Null), 2),
                operation("exists", None, 3),
                operation("delete", None, 4),
                operation("exists", None, 5),
            ],
        ),
    )
    .await;
    assert_eq!(output(&result, 0), json!(false));
    assert_eq!(output(&result, 2), json!(true));
    assert_eq!(output(&result, 4), json!(false));
    assert_eq!(result.entity_state, None);
    for initial_state in [None, Some("null")] {
        let result = run(
            ValueEntity::default(),
            v1(initial_state, vec![operation("exists", None, 1)]),
        )
        .await;
        assert_eq!(output(&result, 0), json!(initial_state.is_some()));
        assert_eq!(result.entity_state.as_deref(), initial_state);
    }
    let result = run(
        ValueEntity::default(),
        v1(None, vec![operation("set", Some(Value::Null), 1)]),
    )
    .await;
    assert_eq!(result.entity_state.as_deref(), Some("null"));
}

#[tokio::test]
async fn entity_failed_deletion_retains_committed_state() {
    let result = run(
        ValueEntity::default(),
        v1(
            Some("null"),
            vec![
                operation("delete-fail", None, 1),
                operation("exists", None, 2),
            ],
        ),
    )
    .await;
    failure(&result, 0);
    assert_eq!(output(&result, 1), json!(true));
    assert_eq!(result.entity_state.as_deref(), Some("null"));
}

#[tokio::test]
async fn entity_absent_input_is_json_null_and_bad_input_is_operation_failure() {
    let mut invalid = operation("input", None, 3);
    invalid.input = Some("not JSON".into());
    let result = run(
        ValueEntity::default(),
        v1(
            Some("1"),
            vec![
                operation("input", None, 1),
                operation("input", Some(Value::Null), 2),
                invalid,
                operation("get", None, 4),
            ],
        ),
    )
    .await;
    assert_eq!(output(&result, 0), Value::Null);
    assert_eq!(output(&result, 1), Value::Null);
    assert_eq!(failure(&result, 2).error_type, "durabletask.Error");
    assert_eq!(output(&result, 3), json!(1));
    assert_eq!(result.entity_state.as_deref(), Some("1"));
}

#[tokio::test]
async fn entity_staged_actions_commit_only_with_success_and_get_contiguous_batch_ids() {
    let result = run(
        ValueEntity::default(),
        v1(
            Some("7"),
            vec![
                operation("actions", None, 1),
                operation("actions-fail", None, 2),
                operation("actions", None, 3),
            ],
        ),
    )
    .await;
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    failure(&result, 1);
    assert_eq!(
        result
            .actions
            .iter()
            .map(|action| action.id)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5]
    );
    for start in [0, 3] {
        let OperationActionType::SendSignal(signal) = result.actions[start]
            .operation_action_type
            .as_ref()
            .unwrap()
        else {
            panic!("expected signal");
        };
        assert_eq!(signal.instance_id, "@mailbox@destination");
        assert_eq!(signal.name, "deliver");
        assert_eq!(
            serde_json::from_str::<Value>(signal.input.as_deref().unwrap()).unwrap(),
            json!({"message": "hello"})
        );
        assert_eq!(signal.scheduled_time, Some(timestamp(schedule())));
        assert!(signal.request_time.is_some());
        let OperationActionType::StartNewOrchestration(child) = result.actions[start + 1]
            .operation_action_type
            .as_ref()
            .unwrap()
        else {
            panic!("expected start");
        };
        assert_eq!(child.name, "Child");
        assert_eq!(child.version.as_deref(), Some("2"));
        assert_eq!(child.scheduled_time, Some(timestamp(schedule())));
        assert_eq!(child.input.as_deref(), Some("{\"order\":1}"));
        assert!(child.request_time.is_some());
    }
}

#[tokio::test]
async fn entity_child_ids_survive_redelivery_rebatching_and_execution_changes() {
    let whole = run(
        ValueEntity::default(),
        v1(
            None,
            vec![
                operation("actions", None, 1),
                operation("actions-fail", None, 2),
                operation("actions", None, 3),
            ],
        ),
    )
    .await;
    let isolated = run(
        ValueEntity::default(),
        v2(None, vec![signal(operation("actions", None, 3))]),
    )
    .await;
    let redelivered = run(
        ValueEntity::default(),
        v1(None, vec![operation("actions", None, 3)]),
    )
    .await;
    let ids = output(&whole, 2);
    assert_eq!(ids, output(&isolated, 0));
    assert_eq!(ids, output(&redelivered, 0));
    assert_ne!(ids, output(&whole, 0));
    assert_ne!(ids[0], ids[1]);
    for (index, id) in ids.as_array().unwrap().iter().enumerate() {
        let id = Uuid::parse_str(id.as_str().unwrap()).unwrap();
        assert_eq!(id.get_version_num(), 5);
        assert_eq!(
            id,
            Uuid::new_v5(&Uuid::from_u128(3), &((index + 1) as i32).to_be_bytes())
        );
    }
}

fn context() -> EntityContext<Value> {
    EntityContext {
        entity_id: EntityId::new("Counter", "a@b").unwrap(),
        operation: "test".into(),
        request_id: Uuid::from_u128(23),
        execution_id: None,
        cancellation: CancellationToken::new(),
        input: None,
        state: None,
        actions: Vec::new(),
        trace_context: None,
    }
}

#[test]
fn entity_start_uses_explicit_id_and_omits_unconfigured_options() {
    let mut context = context();
    assert!(context.state_mut().is_none());
    let child = OrchestrationRef::<(), bool>::new("Child").unwrap();
    let instance = context
        .start_orchestration(
            &child,
            (),
            EntityStartOptions {
                instance_id: Some(InstanceId::new("chosen-child").unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(instance.id().as_str(), "chosen-child");
    let OperationActionType::StartNewOrchestration(action) =
        context.actions[0].operation_action_type.as_ref().unwrap()
    else {
        panic!("expected start");
    };
    assert_eq!(action.instance_id, "chosen-child");
    assert_eq!(action.input.as_deref(), Some("null"));
    assert_eq!(action.version, None);
    assert_eq!(action.scheduled_time, None);
    assert_eq!(action.parent_trace_context, None);
}

#[test]
fn entity_outgoing_validation_does_not_stage_actions_or_consume_ordinals() {
    let mut context = context();
    let target = EntityId::new("Target", "").unwrap();
    let child = OrchestrationRef::<(), ()>::new("Child").unwrap();
    for name in ["", " ", "bad\nname", "bad\0name"] {
        assert!(matches!(
            context.signal_entity(&target, name, (), EntitySignalOptions::default()),
            Err(Error::InvalidArgument(_))
        ));
    }
    for invalid in [
        DateTime::from_timestamp(-62_135_596_801, 0).unwrap(),
        DateTime::from_timestamp(253_402_300_800, 0).unwrap(),
        DateTime::from_timestamp(59, 1_000_000_000).unwrap(),
    ] {
        assert!(matches!(
            context.signal_entity(
                &target,
                "deliver",
                (),
                EntitySignalOptions {
                    scheduled_time: Some(invalid),
                }
            ),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            context.start_orchestration(
                &child,
                (),
                EntityStartOptions {
                    scheduled_start: Some(invalid),
                    ..Default::default()
                }
            ),
            Err(Error::InvalidArgument(_))
        ));
    }
    assert!(context.actions.is_empty());
    let instance = context
        .start_orchestration(&child, (), EntityStartOptions::default())
        .unwrap();
    assert_eq!(
        instance.id().as_str(),
        Uuid::new_v5(&context.request_id, &0_i32.to_be_bytes()).to_string()
    );
}

#[test]
fn entity_outgoing_dates_accept_protobuf_range_endpoints() {
    let mut context = context();
    for scheduled in [
        DateTime::from_timestamp(-62_135_596_800, 0).unwrap(),
        DateTime::from_timestamp(253_402_300_799, 999_999_999).unwrap(),
    ] {
        context
            .signal_entity(
                &EntityId::new("Target", "").unwrap(),
                "deliver",
                (),
                EntitySignalOptions {
                    scheduled_time: Some(scheduled),
                },
            )
            .unwrap();
    }
    assert_eq!(context.actions.len(), 2);
}

#[derive(Deserialize)]
struct FragileState(i64);

impl Serialize for FragileState {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            -1 => Err(serde::ser::Error::custom("state cannot serialize")),
            -2 => panic!("state serialization panic"),
            value => serializer.serialize_i64(value),
        }
    }
}

struct FragileEntity;

#[async_trait::async_trait]
impl Entity for FragileEntity {
    type State = FragileState;

    async fn dispatch(&self, context: &mut EntityContext<FragileState>) -> Result<Value> {
        if context.operation == "set" {
            context.set_state(FragileState(context.input()?));
            stage_actions(context)?;
        }
        Ok(json!(context.state().map(|state| state.0)))
    }
}

#[tokio::test]
async fn entity_state_serialization_errors_and_panics_roll_back_without_clone() {
    for (invalid, error_type) in [(-1, "durabletask.Error"), (-2, "RustPanic")] {
        let result = run(
            FragileEntity,
            v2(
                Some("4"),
                vec![
                    call(operation("set", Some(json!(10)), 1)),
                    call(operation("set", Some(json!(invalid)), 2)),
                    signal(operation("get", None, 3)),
                ],
            ),
        )
        .await;
        assert_eq!(output(&result, 0), json!(10));
        assert_eq!(failure(&result, 1).error_type, error_type);
        assert!(failure(&result, 1).is_non_retriable);
        assert_eq!(output(&result, 2), json!(10));
        assert_eq!(result.entity_state.as_deref(), Some("10"));
        assert_eq!(result.actions.len(), 3);
        assert_eq!(result.operation_infos.len(), 3);
        assert!(result.failure_details.is_none());
    }
}

#[derive(Serialize, Deserialize)]
struct LocalState {
    count: Cell<i64>,
}

struct LocalStateEntity;

#[async_trait::async_trait]
impl Entity for LocalStateEntity {
    type State = LocalState;

    async fn dispatch(&self, context: &mut EntityContext<LocalState>) -> Result<Value> {
        tokio::task::yield_now().await;
        let state = context.state().unwrap();
        if context.operation != "get" {
            state.count.set(state.count.get() + 1);
        }
        if context.operation == "fail" {
            return Err(Error::InvalidArgument("rejected mutation".into()));
        }
        Ok(json!(state.count.get()))
    }
}

#[tokio::test]
async fn entity_state_needs_send_but_not_sync_or_clone() {
    let result = run(
        LocalStateEntity,
        v1(
            Some("{\"count\":7}"),
            vec![
                operation("increment", None, 1),
                operation("fail", None, 2),
                operation("get", None, 3),
            ],
        ),
    )
    .await;
    assert_eq!(output(&result, 0), json!(8));
    failure(&result, 1);
    assert_eq!(output(&result, 2), json!(8));
    assert_eq!(result.entity_state.as_deref(), Some("{\"count\":8}"));
}

struct OutputEntity;

#[async_trait::async_trait]
impl Entity for OutputEntity {
    type State = Value;

    async fn dispatch(&self, context: &mut EntityContext<Value>) -> Result<Value> {
        if context.operation == "get" {
            return Ok(context.state().cloned().unwrap_or(Value::Null));
        }
        let input = context.input()?;
        context.set_state(json!("uncommitted"));
        stage_actions(context)?;
        Ok(serde_json::to_value(FragileState(input))?)
    }
}

#[tokio::test]
async fn entity_output_conversion_errors_and_panics_discard_working_changes() {
    for (invalid, error_type) in [(-1, "durabletask.Error"), (-2, "RustPanic")] {
        let result = run(
            OutputEntity,
            v1(
                Some("7"),
                vec![
                    operation("output", Some(json!(invalid)), 1),
                    operation("get", None, 2),
                ],
            ),
        )
        .await;
        assert_eq!(failure(&result, 0).error_type, error_type);
        assert_eq!(output(&result, 1), json!(7));
        assert_eq!(result.entity_state.as_deref(), Some("7"));
        assert!(result.actions.is_empty());
    }
}

#[test]
fn entity_outgoing_serialization_errors_do_not_stage_actions() {
    let mut context = context();
    let target = EntityId::new("Target", "").unwrap();
    assert!(matches!(
        context.signal_entity(
            &target,
            "deliver",
            FragileState(-1),
            EntitySignalOptions::default()
        ),
        Err(Error::Serialization(_))
    ));
    assert!(matches!(
        context.start_orchestration(
            &OrchestrationRef::<FragileState, ()>::new("Child").unwrap(),
            FragileState(-1),
            EntityStartOptions::default()
        ),
        Err(Error::Serialization(_))
    ));
    assert!(context.actions.is_empty());
}

#[tokio::test]
async fn entity_dispatch_panics_are_per_operation_non_retriable_failures() {
    for (name, message) in [
        ("panic", "dispatch panic"),
        ("panic-after-await", "poll panic"),
        ("panic-non-string", "non-string panic payload"),
    ] {
        let result = run(
            ValueEntity::default(),
            v1(
                None,
                vec![
                    operation("set", Some(json!(9)), 1),
                    operation(name, None, 2),
                    operation("get", None, 3),
                ],
            ),
        )
        .await;
        assert_eq!(failure(&result, 1).error_type, "RustPanic");
        assert_eq!(failure(&result, 1).error_message, message);
        assert!(failure(&result, 1).is_non_retriable);
        assert_eq!(output(&result, 2), json!(9));
        assert_eq!(result.entity_state.as_deref(), Some("9"));
        assert!(result.actions.is_empty());
    }
}

struct CreationPanic;

impl Entity for CreationPanic {
    type State = Value;

    fn dispatch<'a, 'b, 'async_trait>(
        &'a self,
        _context: &'b mut EntityContext<Self::State>,
    ) -> Pin<Box<dyn Future<Output = Result<Value>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        Self: 'async_trait,
    {
        panic!("future construction panic");
    }
}

#[tokio::test]
async fn entity_catches_panics_while_constructing_dispatch_futures() {
    let result = run(
        CreationPanic,
        v1(Some("3"), vec![operation("panic", None, 1)]),
    )
    .await;
    assert_eq!(failure(&result, 0).error_type, "RustPanic");
    assert_eq!(
        failure(&result, 0).error_message,
        "future construction panic"
    );
    assert!(failure(&result, 0).is_non_retriable);
    assert_eq!(result.entity_state.as_deref(), Some("3"));
}

fn assert_batch_failure(result: &proto::EntityBatchResult, error_type: &str) {
    assert_eq!(
        result.failure_details.as_ref().unwrap().error_type,
        error_type
    );
    assert!(result.results.is_empty());
    assert!(result.actions.is_empty());
    assert!(result.operation_infos.is_empty());
    assert_eq!(result.entity_state, None);
    assert!(!result.requires_state);
}

#[tokio::test]
async fn entity_bad_initial_state_has_no_partial_results_actions_state_or_metadata() {
    for state in ["invalid JSON", "null", "\"wrong type\""] {
        for legacy in [true, false] {
            let operations = vec![operation("set", Some(json!(10)), 1)];
            let request = if legacy {
                v1(Some(state), operations)
            } else {
                v2(Some(state), operations.into_iter().map(call).collect())
            };
            let result = run(FragileEntity, request).await;
            assert_batch_failure(&result, "durabletask.Error");
        }
    }
}

#[derive(Serialize)]
struct PanickingState;

impl<'de> Deserialize<'de> for PanickingState {
    fn deserialize<D: serde::Deserializer<'de>>(
        _deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        panic!("state deserialization panic");
    }
}

struct PanickingStateEntity;

#[async_trait::async_trait]
impl Entity for PanickingStateEntity {
    type State = PanickingState;

    async fn dispatch(&self, _context: &mut EntityContext<PanickingState>) -> Result<Value> {
        panic!("dispatch must not run");
    }
}

#[tokio::test]
async fn entity_initial_deserialization_panics_are_atomic_batch_failures() {
    let result = run(
        PanickingStateEntity,
        v2(Some("null"), vec![call(operation("anything", None, 1))]),
    )
    .await;
    assert_batch_failure(&result, "RustPanic");
    let failure = result.failure_details.unwrap();
    assert_eq!(failure.error_message, "state deserialization panic");
    assert!(failure.is_non_retriable);
}

#[tokio::test]
async fn entity_empty_batches_preserve_and_validate_state_without_requesting_it() {
    for state in [None, Some("null"), Some("{\"counter\":1}")] {
        for request in [v1(state, Vec::new()), v2(state, Vec::new())] {
            let result = run(ValueEntity::default(), request).await;
            assert!(result.results.is_empty());
            assert!(result.actions.is_empty());
            assert!(result.operation_infos.is_empty());
            assert!(result.failure_details.is_none());
            assert_eq!(result.entity_state.as_deref(), state);
            assert!(!result.requires_state);
        }
    }
    let result = run(ValueEntity::default(), v2(Some("invalid"), Vec::new())).await;
    assert_batch_failure(&result, "durabletask.Error");
}

#[tokio::test]
async fn entity_v2_operation_infos_preserve_exact_ids_and_call_destinations() {
    let mut uppercase = operation("get", None, 0x1234abcdef);
    uppercase.request_id = uppercase.request_id.to_uppercase();
    let uppercase_id = uppercase.request_id.clone();
    let result = run(
        ValueEntity::default(),
        v2(
            None,
            vec![
                signal(uppercase),
                call(operation("fail", None, 2)),
                call(operation("get", None, 3)),
            ],
        ),
    )
    .await;
    assert_eq!(result.results.len(), 3);
    assert_eq!(
        result.operation_infos,
        [
            proto::OperationInfo {
                request_id: uppercase_id,
                response_destination: None,
            },
            proto::OperationInfo {
                request_id: request_id(2),
                response_destination: Some(proto::OrchestrationInstance {
                    instance_id: "caller".into(),
                    execution_id: Some("caller-execution".into()),
                }),
            },
            proto::OperationInfo {
                request_id: request_id(3),
                response_destination: Some(proto::OrchestrationInstance {
                    instance_id: "caller".into(),
                    execution_id: Some("caller-execution".into()),
                }),
            },
        ]
    );
    failure(&result, 1);
    assert!(!result.requires_state);
    let legacy = run(
        ValueEntity::default(),
        v1(None, vec![operation("get", None, 1)]),
    )
    .await;
    assert!(legacy.operation_infos.is_empty());
}

#[tokio::test]
async fn entity_context_identity_and_v1_trace_are_preserved() {
    for request in [
        v1(None, vec![operation("inspect", None, 17)]),
        v2(None, vec![signal(operation("inspect", None, 17))]),
    ] {
        let is_v1 = matches!(&request, Request::V1(_));
        let result = run(ValueEntity::default(), request).await;
        assert_eq!(
            output(&result, 0),
            json!({
                "entity": "@counter@a@b",
                "operation": "inspect",
                "request": request_id(17),
                "execution": if is_v1 { None } else { Some("entity-execution") },
                "canceled": false,
            })
        );
    }
    let trace = proto::TraceContext {
        trace_parent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        trace_state: Some("vendor=value".into()),
        ..Default::default()
    };
    let mut traced = operation("actions", None, 1);
    traced.trace_context = Some(trace.clone());
    let result = run(ValueEntity::default(), v1(None, vec![traced])).await;
    for action in result.actions {
        let parent = match action.operation_action_type.unwrap() {
            OperationActionType::SendSignal(action) => action.parent_trace_context,
            OperationActionType::StartNewOrchestration(action) => action.parent_trace_context,
        };
        assert_eq!(parent, Some(trace.clone()));
    }
}

async fn assert_protocol_error(request: Request) {
    let entity = ValueEntity::default();
    let calls = entity.calls.clone();
    let result = handler(entity)(
        request,
        CancellationToken::new(),
        String::new(),
        4 * 1024 * 1024,
    )
    .await;
    assert!(
        matches!(result, Err(Error::Protocol(_))),
        "expected protocol error, got {result:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn entity_rejects_invalid_uuids_before_dispatching_any_operation() {
    for id in [
        "",
        "not-a-uuid",
        "42",
        "zzzzzzzz-0000-0000-0000-000000000000",
    ] {
        let mut invalid = operation("get", None, 2);
        invalid.request_id = id.to_owned();
        assert_protocol_error(v1(
            None,
            vec![operation("set", Some(json!(1)), 1), invalid.clone()],
        ))
        .await;
        assert_protocol_error(v2(
            None,
            vec![
                signal(operation("set", Some(json!(1)), 1)),
                signal(invalid.clone()),
            ],
        ))
        .await;
        assert_protocol_error(v2(None, vec![call(invalid)])).await;
    }
}

#[tokio::test]
async fn entity_rejects_missing_or_invalid_call_parents() {
    for (parent, execution) in [
        (None, None),
        (None, Some("orphan-execution")),
        (Some(""), None),
        (Some("bad\nparent"), None),
        (Some("parent"), Some("")),
        (Some("parent"), Some("bad\nexecution")),
    ] {
        let mut event = call(operation("get", None, 1));
        let Some(EventType::EntityOperationCalled(operation)) = &mut event.event_type else {
            unreachable!();
        };
        operation.parent_instance_id = parent.map(str::to_owned);
        operation.parent_execution_id = execution.map(str::to_owned);
        assert_protocol_error(v2(None, vec![event])).await;
    }
    let mut event = call(operation("get", None, 1));
    let Some(EventType::EntityOperationCalled(operation)) = &mut event.event_type else {
        unreachable!();
    };
    operation.parent_execution_id = None;
    let result = run(ValueEntity::default(), v2(None, vec![event])).await;
    assert_eq!(
        result.operation_infos[0].response_destination,
        Some(proto::OrchestrationInstance {
            instance_id: "caller".into(),
            execution_id: None,
        })
    );
}

#[tokio::test]
async fn entity_rejects_non_operation_events_including_all_lock_events() {
    for event_type in [
        None,
        Some(EventType::EntityLockRequested(Default::default())),
        Some(EventType::EntityLockGranted(Default::default())),
        Some(EventType::EntityUnlockSent(Default::default())),
        Some(EventType::EntityOperationCompleted(Default::default())),
        Some(EventType::EntityOperationFailed(Default::default())),
        Some(EventType::ExecutionStarted(Default::default())),
        Some(EventType::TimerFired(Default::default())),
    ] {
        assert_protocol_error(v2(
            None,
            vec![
                signal(operation("set", Some(json!(1)), 1)),
                proto::HistoryEvent {
                    event_type,
                    ..Default::default()
                },
            ],
        ))
        .await;
    }
}

#[tokio::test]
async fn entity_validates_optional_targets_for_signals_and_calls() {
    for is_call in [true, false] {
        for target in [
            "not-an-entity",
            "@other@a@b",
            "@counter@wrong-key",
            "@counter@A@b",
        ] {
            let mut event = if is_call {
                call(operation("get", None, 1))
            } else {
                signal(operation("get", None, 1))
            };
            match event.event_type.as_mut().unwrap() {
                EventType::EntityOperationCalled(operation) => {
                    operation.target_instance_id = Some(target.into())
                }
                EventType::EntityOperationSignaled(operation) => {
                    operation.target_instance_id = Some(target.into())
                }
                _ => unreachable!(),
            }
            assert_protocol_error(v2(None, vec![event])).await;
        }
    }
    let mut event = signal(operation("get", None, 1));
    let Some(EventType::EntityOperationSignaled(operation)) = &mut event.event_type else {
        unreachable!();
    };
    operation.target_instance_id = Some("@COUNTER@a@b".into());
    let result = run(ValueEntity::default(), v2(None, vec![event])).await;
    assert_eq!(output(&result, 0), Value::Null);
}

#[tokio::test]
async fn entity_rejects_invalid_batch_identity_execution_and_operation_names() {
    for id in ["", "counter", "@@key", "@counter@bad\nkey"] {
        assert_protocol_error(Request::V1(proto::EntityBatchRequest {
            instance_id: id.into(),
            ..Default::default()
        }))
        .await;
        assert_protocol_error(Request::V2(proto::EntityRequest {
            instance_id: id.into(),
            ..Default::default()
        }))
        .await;
    }
    for execution in [" ", "bad\nexecution"] {
        assert_protocol_error(Request::V2(proto::EntityRequest {
            instance_id: "@counter@key".into(),
            execution_id: execution.into(),
            ..Default::default()
        }))
        .await;
    }
    for name in ["", " ", "bad\noperation"] {
        assert_protocol_error(v1(None, vec![operation(name, None, 1)])).await;
        assert_protocol_error(v2(None, vec![call(operation(name, None, 1))])).await;
    }
}

#[tokio::test]
async fn entity_rejects_invalid_protocol_timestamps() {
    for invalid in [
        prost_types::Timestamp {
            seconds: 253_402_300_800,
            nanos: 0,
        },
        prost_types::Timestamp {
            seconds: -62_135_596_801,
            nanos: 0,
        },
        prost_types::Timestamp {
            seconds: 0,
            nanos: 1_000_000_000,
        },
        prost_types::Timestamp {
            seconds: 0,
            nanos: -1,
        },
    ] {
        let mut event = signal(operation("get", None, 1));
        event.timestamp = Some(invalid);
        assert_protocol_error(v2(None, vec![event])).await;
        for is_call in [true, false] {
            let mut event = if is_call {
                call(operation("get", None, 1))
            } else {
                signal(operation("get", None, 1))
            };
            match event.event_type.as_mut().unwrap() {
                EventType::EntityOperationCalled(operation) => {
                    operation.scheduled_time = Some(invalid)
                }
                EventType::EntityOperationSignaled(operation) => {
                    operation.scheduled_time = Some(invalid)
                }
                _ => unreachable!(),
            }
            assert_protocol_error(v2(None, vec![event])).await;
        }
    }
}

#[tokio::test]
async fn entity_operation_timestamps_measure_real_execution_including_awaits() {
    let before = Utc::now();
    let result = run(
        ValueEntity::default(),
        v1(
            None,
            vec![operation("wait", None, 1), operation("wait-fail", None, 2)],
        ),
    )
    .await;
    let after = Utc::now();
    for result in result.results {
        let (start, end) = match result.result_type.unwrap() {
            ResultType::Success(result) => (result.start_time_utc, result.end_time_utc),
            ResultType::Failure(result) => (result.start_time_utc, result.end_time_utc),
        };
        let start = datetime(start.unwrap()).unwrap();
        let end = datetime(end.unwrap()).unwrap();
        assert!(before <= start);
        assert!(start < end);
        assert!(end <= after);
        assert!((end - start).num_milliseconds() >= 2);
    }
}

#[tokio::test]
async fn entity_cancellation_abandons_entire_batch_instead_of_persisting_failures() {
    for cancel_operation in ["cancel", "cancel-but-return-success"] {
        let entity = ValueEntity::default();
        let calls = entity.calls.clone();
        let cancellation = CancellationToken::new();
        let result = handler(entity)(
            v2(
                None,
                vec![
                    signal(operation("actions", None, 1)),
                    call(operation(cancel_operation, None, 2)),
                    signal(operation("get", None, 3)),
                ],
            ),
            cancellation.clone(),
            String::new(),
            4 * 1024 * 1024,
        )
        .await;
        assert!(matches!(result, Err(Error::Canceled)));
        assert!(cancellation.is_cancelled());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn entity_precanceled_batches_do_not_dispatch_operations() {
    let entity = ValueEntity::default();
    let calls = entity.calls.clone();
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let result = handler(entity)(
        v1(None, vec![operation("get", None, 1)]),
        cancellation,
        String::new(),
        4 * 1024 * 1024,
    )
    .await;
    assert!(matches!(result, Err(Error::Canceled)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn entity_uncanceled_canceled_errors_are_ordinary_operation_failures() {
    let result = run(
        ValueEntity::default(),
        v2(
            Some("7"),
            vec![
                call(operation("canceled-error", None, 1)),
                call(operation("get", None, 2)),
            ],
        ),
    )
    .await;
    assert_eq!(failure(&result, 0).error_type, "durabletask.Error");
    assert!(failure(&result, 0).error_message.contains("canceled"));
    assert_eq!(output(&result, 1), json!(7));
    assert_eq!(result.entity_state.as_deref(), Some("7"));
    assert_eq!(result.operation_infos.len(), 2);
}
