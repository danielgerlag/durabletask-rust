//! Entity execution and critical-section contracts against the scheduler.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use durabletask::{
    Completion, EntityId, Error, Instance, InstanceId, OrchestrationRef, Payload, TaskFailure,
    Worker, WorkerOptions,
    client::{
        Client, EntityCleanupOptions, EntityGetOptions, EntityMetadata, EntityQueryOptions,
        EventOptions, GetOptions, SignalOptions, StartOptions, Terminal, WaitOptions,
    },
    entity::{Entity, EntityContext, EntitySignalOptions, EntityStartOptions},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{RunningWorker, connection};

const TEST_TIMEOUT: Duration = Duration::from_secs(90);
const POLL_TIMEOUT: Duration = Duration::from_secs(30);

fn instance_id() -> InstanceId {
    InstanceId::new(Uuid::new_v4().to_string()).unwrap()
}

fn start_options() -> StartOptions {
    StartOptions {
        instance_id: Some(instance_id()),
        ..Default::default()
    }
}

fn entity_id(name: &str) -> EntityId {
    EntityId::new(name, Uuid::new_v4().to_string()).unwrap()
}

async fn supervised<F: Future>(running: &mut RunningWorker, test: F) -> F::Output {
    tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker stopped during entity test: {result:?}"),
        result = tokio::time::timeout(TEST_TIMEOUT, test) => result.expect("entity test timed out"),
    }
}

async fn completed<O: DeserializeOwned + Debug>(client: &Client, instance: &Instance<O>) -> O {
    match client
        .wait(
            instance,
            WaitOptions {
                timeout: POLL_TIMEOUT,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    {
        Terminal::Completed {
            output: Payload::Present(output),
        } => output,
        other => panic!("expected a completed entity workflow, got {other:?}"),
    }
}

async fn metadata_until(
    client: &Client,
    id: &EntityId,
    predicate: impl Fn(&EntityMetadata) -> bool,
) -> EntityMetadata {
    tokio::time::timeout(POLL_TIMEOUT, async {
        loop {
            if let Some(metadata) = client
                .get_entity(id, EntityGetOptions::default())
                .await
                .unwrap()
                && predicate(&metadata)
            {
                return metadata;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("entity {id} never reached the expected persisted state"))
}

async fn state(client: &Client, id: &EntityId, expected: Value) -> EntityMetadata {
    metadata_until(client, id, |metadata| {
        metadata.state == Payload::Present(expected.clone())
    })
    .await
}

async fn status(client: &Client, id: &InstanceId, expected: &str) {
    tokio::time::timeout(POLL_TIMEOUT, async {
        loop {
            if let Some(metadata) = client.get(id, GetOptions::default()).await.unwrap() {
                if metadata.custom_status == Payload::Present(json!(expected)) {
                    return;
                }
                assert!(
                    !metadata.runtime_status.is_terminal(),
                    "workflow terminated before status {expected}: {metadata:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("workflow did not persist the expected custom status");
}

#[derive(Default, Debug)]
struct Observation {
    active: usize,
    maximum_active: usize,
    increments: usize,
    requests: Vec<Uuid>,
    execution_times: Vec<DateTime<Utc>>,
}

#[derive(Clone, Default)]
struct Counter {
    observations: Arc<Mutex<BTreeMap<EntityId, Observation>>>,
    child: Option<OrchestrationRef<i64, i64>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Effects {
    target: EntityId,
    child_id: InstanceId,
    amount: i64,
    scheduled_time: Option<DateTime<Utc>>,
}

fn rejected_operation() -> TaskFailure {
    let mut failure =
        TaskFailure::new("RejectedEntityOperation", "operation rolled back").non_retriable();
    failure.stack_trace = Some("entity test dispatch".into());
    failure.inner = Some(Box::new(TaskFailure::new(
        "ValidationFailure",
        "test rejection",
    )));
    failure.properties.insert("committed".into(), json!(false));
    failure.properties.insert("code".into(), json!(409));
    failure
}

#[async_trait::async_trait]
impl Entity for Counter {
    type State = Value;

    async fn dispatch(&self, ctx: &mut EntityContext<Self::State>) -> durabletask::Result<Value> {
        assert!(!ctx.cancellation.is_cancelled());
        assert!(!ctx.request_id.is_nil());
        match ctx.operation.as_str() {
            "add" => {
                let amount = ctx.input::<i64>()?;
                let before = ctx.state().and_then(Value::as_i64).unwrap_or(0);
                {
                    let mut observations = self.observations.lock().unwrap();
                    let observation = observations.entry(ctx.entity_id.clone()).or_default();
                    observation.active += 1;
                    observation.maximum_active = observation.maximum_active.max(observation.active);
                    observation.requests.push(ctx.request_id);
                    observation.execution_times.push(Utc::now());
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
                ctx.set_state(json!(before + amount));
                {
                    let mut observations = self.observations.lock().unwrap();
                    let observation = observations.get_mut(&ctx.entity_id).unwrap();
                    observation.active -= 1;
                    observation.increments += 1;
                }
                Ok(json!(before + amount))
            }
            "get" => Ok(ctx.state().cloned().unwrap_or(Value::Null)),
            "inspect" => Ok(json!({
                "exists": ctx.state().is_some(),
                "state": ctx.state(),
            })),
            "set" => {
                let value = ctx.input::<Value>()?;
                ctx.set_state(value.clone());
                Ok(value)
            }
            "delete" => {
                ctx.delete_state();
                Ok(Value::Null)
            }
            "fail" => {
                if let Some(value) = ctx.state_mut() {
                    *value = json!(-999);
                } else {
                    ctx.set_state(json!(-999));
                }
                Err(rejected_operation().into())
            }
            "effects" | "fail_effects" => {
                let effects = ctx.input::<Effects>()?;
                ctx.set_state(json!(effects.amount));
                ctx.signal_entity(
                    &effects.target,
                    "add",
                    effects.amount,
                    EntitySignalOptions {
                        scheduled_time: effects.scheduled_time,
                    },
                )?;
                let child = ctx.start_orchestration(
                    self.child.as_ref().expect("registered effects child"),
                    effects.amount,
                    EntityStartOptions {
                        instance_id: Some(effects.child_id),
                        ..Default::default()
                    },
                )?;
                if ctx.operation == "fail_effects" {
                    return Err(rejected_operation().into());
                }
                Ok(json!(child.id()))
            }
            "large_response" => {
                ctx.set_state(json!(-999));
                Ok(json!("x".repeat(8192)))
            }
            other => Err(TaskFailure::new("UnknownOperation", other).into()),
        }
    }
}

fn counter_worker(name: &str, counter: Counter) -> Worker {
    let mut worker = Worker::new(connection());
    worker.register_entity(name, counter).unwrap();
    worker
}

#[tokio::test(flavor = "multi_thread")]
async fn basic_client_signals_and_orchestrator_calls_and_signals() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("E2E-Basic-Counter");
    let flow = OrchestrationRef::<EntityId, Vec<i64>>::new("e2e-basic-entity-flow").unwrap();
    let mut worker = counter_worker("E2E-BASIC-COUNTER", Counter::default());
    worker
        .register_orchestration(&flow, |ctx, id| async move {
            let first = ctx.call_entity::<_, i64>(&id, "get", ())?.await?;
            ctx.signal_entity(&id, "add", 2)?;
            let second = ctx.call_entity::<_, i64>(&id, "get", ())?.await?;
            let third = ctx.call_entity::<_, i64>(&id, "add", 3)?.await?;
            Ok(Completion::Complete(vec![first, second, third]))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        assert!(
            client
                .get_entity::<Value>(&id, EntityGetOptions::default())
                .await
                .unwrap()
                .is_none()
        );
        client
            .signal_entity(&id, "add", 10, SignalOptions::default())
            .await
            .unwrap();
        let metadata = state(&client, &id, json!(10)).await;
        assert_eq!(metadata.id, id);
        assert!(metadata.last_modified.is_some());
        assert_eq!(metadata.locked_by, None);
        let instance = client
            .start(&flow, id.clone(), start_options())
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, [10, 12, 15]);
        state(&client, &id, json!(15)).await;
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_async_client_increments_are_serial_per_entity() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("e2e-concurrent-counter");
    let counter = Counter::default();
    let observations = counter.observations.clone();
    let mut running = RunningWorker::start(counter_worker("e2e-concurrent-counter", counter));
    supervised(&mut running, async {
        let sends = (0..24).map(|_| client.signal_entity(&id, "add", 1, SignalOptions::default()));
        for result in futures::future::join_all(sends).await {
            result.unwrap();
        }
        state(&client, &id, json!(24)).await;
        let observations = observations.lock().unwrap();
        let observation = observations.get(&id).unwrap();
        assert_eq!(observation.increments, 24);
        assert_eq!(observation.maximum_active, 1);
        assert_eq!(observation.active, 0);
        assert_eq!(
            observation.requests.iter().collect::<BTreeSet<_>>().len(),
            24
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_client_request_id_is_preserved_without_assuming_deduplication() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("e2e-request-id-counter");
    let counter = Counter::default();
    let observations = counter.observations.clone();
    let request_id = Uuid::new_v4();
    let options = SignalOptions {
        request_id: Some(request_id),
        ..Default::default()
    };
    let flow = OrchestrationRef::<EntityId, i64>::new("e2e-request-id-read").unwrap();
    let mut worker = counter_worker("e2e-request-id-counter", counter);
    worker
        .register_orchestration(&flow, |ctx, id| async move {
            Ok(Completion::Complete(
                ctx.call_entity::<_, i64>(&id, "get", ())?.await?,
            ))
        })
        .unwrap();
    // The pinned emulator delivers each accepted signal, even with identical request IDs.
    for _ in 0..3 {
        client
            .signal_entity(&id, "add", 7, options.clone())
            .await
            .unwrap();
    }
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let first = client
            .start(&flow, id.clone(), start_options())
            .await
            .unwrap();
        assert_eq!(completed(&client, &first).await, 21);
        client.signal_entity(&id, "add", 7, options).await.unwrap();
        let second = client
            .start(&flow, id.clone(), start_options())
            .await
            .unwrap();
        assert_eq!(completed(&client, &second).await, 28);
        let observations = observations.lock().unwrap();
        let observation = observations.get(&id).unwrap();
        assert_eq!(observation.increments, 4);
        assert_eq!(observation.requests, [request_id; 4]);
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn structured_call_failure_rolls_back_only_failed_operation() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("e2e-rollback-counter");
    let flow =
        OrchestrationRef::<EntityId, (i64, TaskFailure, i64)>::new("e2e-rollback-entity-flow")
            .unwrap();
    let mut worker = counter_worker("e2e-rollback-counter", Counter::default());
    worker
        .register_orchestration(&flow, |ctx, id| async move {
            let first = ctx.call_entity::<_, i64>(&id, "add", 20)?.await?;
            let failure = match ctx.call_entity::<_, Value>(&id, "fail", ())?.await {
                Err(Error::TaskFailed(failure)) => *failure,
                other => panic!("entity call did not return structured task failure: {other:?}"),
            };
            let after_failure = ctx.call_entity::<_, i64>(&id, "get", ())?.await?;
            assert_eq!(after_failure, first);
            let final_value = ctx.call_entity::<_, i64>(&id, "add", 2)?.await?;
            Ok(Completion::Complete((first, failure, final_value)))
        })
        .unwrap();
    // All three signals are ready before the worker starts; the middle operation fails.
    for (operation, amount) in [("add", 10), ("fail", 0), ("add", 3)] {
        client
            .signal_entity(&id, operation, amount, SignalOptions::default())
            .await
            .unwrap();
    }
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        state(&client, &id, json!(13)).await;
        let instance = client
            .start(&flow, id.clone(), start_options())
            .await
            .unwrap();
        let (first, failure, final_value) = completed(&client, &instance).await;
        assert_eq!(first, 33);
        assert_eq!(failure, rejected_operation());
        assert_eq!(final_value, 35);
        state(&client, &id, json!(35)).await;
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn get_query_pagination_and_state_survive_worker_restart() {
    let client = Client::connect(connection()).await.unwrap();
    let prefix = Uuid::new_v4().to_string();
    let ids: Vec<_> = (0..5)
        .map(|index| EntityId::new("e2e-persisted-counter", format!("{prefix}-{index}")).unwrap())
        .collect();
    let mut running =
        RunningWorker::start(counter_worker("e2e-persisted-counter", Counter::default()));
    supervised(&mut running, async {
        for (index, id) in ids.iter().enumerate() {
            client
                .signal_entity(id, "add", index + 10, SignalOptions::default())
                .await
                .unwrap();
            state(&client, id, json!(index + 10)).await;
            let without_state = client
                .get_entity::<Value>(
                    id,
                    EntityGetOptions {
                        include_state: false,
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(without_state.id, *id);
            assert_eq!(without_state.state, Payload::NotRequested);
        }
        let mut continuation = None;
        let mut tokens = BTreeSet::new();
        let mut found = BTreeMap::new();
        let mut pages = 0;
        loop {
            let page = client
                .query_entities::<Value>(EntityQueryOptions {
                    instance_id_prefix: Some(format!("@e2e-persisted-counter@{prefix}")),
                    include_state: true,
                    page_size: 2,
                    continuation,
                    ..Default::default()
                })
                .await
                .unwrap();
            pages += 1;
            assert!(pages <= 10, "entity pagination never terminated");
            assert!(page.items.len() <= 2);
            for metadata in page.items {
                assert!(metadata.last_modified.is_some());
                assert_eq!(metadata.backlog_queue_size, 0);
                assert_eq!(metadata.locked_by, None);
                assert!(
                    found.insert(metadata.id, metadata.state).is_none(),
                    "entity appeared in more than one page"
                );
            }
            continuation = page.continuation;
            match &continuation {
                Some(token) => assert!(tokens.insert(token.clone()), "repeated continuation"),
                None => break,
            }
        }
        assert!(
            pages >= 3,
            "five records with a two-item page require pagination"
        );
        let expected: BTreeMap<_, _> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| (id.clone(), Payload::Present(json!(index + 10))))
            .collect();
        assert_eq!(found, expected);
    })
    .await;
    running.stop().await;

    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            client
                .get_entity::<Value>(id, EntityGetOptions::default())
                .await
                .unwrap()
                .unwrap()
                .state,
            Payload::Present(json!(index + 10)),
            "state must be service-owned, not held by the stopped worker"
        );
    }
    let mut restarted =
        RunningWorker::start(counter_worker("e2e-persisted-counter", Counter::default()));
    supervised(&mut restarted, async {
        for (index, id) in ids.iter().enumerate() {
            client
                .signal_entity(id, "add", 100, SignalOptions::default())
                .await
                .unwrap();
            state(&client, id, json!(index + 110)).await;
        }
    })
    .await;
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn json_null_state_is_distinct_from_deleted_state() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("e2e-null-state");
    let flow = OrchestrationRef::<EntityId, Vec<Value>>::new("e2e-null-state-flow").unwrap();
    let mut worker = counter_worker("e2e-null-state", Counter::default());
    worker
        .register_orchestration(&flow, |ctx, id| async move {
            let before = ctx.call_entity::<_, Value>(&id, "inspect", ())?.await?;
            let _: Value = ctx.call_entity(&id, "set", Value::Null)?.await?;
            let present = ctx.call_entity::<_, Value>(&id, "inspect", ())?.await?;
            ctx.set_custom_status("null-persisted")?;
            ctx.wait_for_event::<()>("delete")?.await?;
            let _: Value = ctx.call_entity(&id, "delete", ())?.await?;
            let deleted = ctx.call_entity::<_, Value>(&id, "inspect", ())?.await?;
            Ok(Completion::Complete(vec![before, present, deleted]))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client
            .start(&flow, id.clone(), start_options())
            .await
            .unwrap();
        status(&client, instance.id(), "null-persisted").await;
        let metadata = client
            .get_entity::<Value>(&id, EntityGetOptions::default())
            .await
            .unwrap()
            .expect("JSON null is an existing entity state");
        assert_eq!(metadata.state, Payload::Present(Value::Null));
        let page = client
            .query_entities::<Value>(EntityQueryOptions {
                instance_id_prefix: Some(id.to_string()),
                include_state: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, id);
        assert_eq!(page.items[0].state, Payload::Present(Value::Null));
        client
            .raise_event(instance.id(), "delete", (), EventOptions::default())
            .await
            .unwrap();
        assert_eq!(
            completed(&client, &instance).await,
            [
                json!({"exists": false, "state": null}),
                json!({"exists": true, "state": null}),
                json!({"exists": false, "state": null}),
            ]
        );
        assert!(
            client
                .get_entity::<Value>(&id, EntityGetOptions::default())
                .await
                .unwrap()
                .is_none(),
            "deleted state must not be represented as persisted JSON null"
        );
        let persistent = client
            .query_entities::<Value>(EntityQueryOptions {
                instance_id_prefix: Some(id.to_string()),
                include_state: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(persistent.items.is_empty());
        let transient = client
            .query_entities::<Value>(EntityQueryOptions {
                instance_id_prefix: Some(id.to_string()),
                include_state: true,
                include_transient: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            transient.items.is_empty(),
            "the emulator removes an idle entity after its state is deleted"
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn outgoing_signals_and_child_starts_commit_only_on_success() {
    let client = Client::connect(connection()).await.unwrap();
    let source = entity_id("e2e-entity-effects");
    let committed_target = entity_id("e2e-entity-effects");
    let rejected_target = entity_id("e2e-entity-effects");
    let committed_child = instance_id();
    let rejected_child = instance_id();
    let child = OrchestrationRef::<i64, i64>::new("e2e-entity-started-child").unwrap();
    let flow = OrchestrationRef::<(EntityId, Effects, Effects), TaskFailure>::new(
        "e2e-entity-effects-flow",
    )
    .unwrap();
    let mut worker = counter_worker(
        "e2e-entity-effects",
        Counter {
            child: Some(child.clone()),
            ..Default::default()
        },
    );
    worker
        .register_orchestration(&child, |_, input| async move {
            Ok(Completion::Complete(input * 2))
        })
        .unwrap();
    worker
        .register_orchestration(&flow, |ctx, (source, commit, reject)| async move {
            let started_id = ctx
                .call_entity::<_, InstanceId>(&source, "effects", &commit)?
                .await?;
            assert_eq!(started_id, commit.child_id);
            let failure = match ctx
                .call_entity::<_, Value>(&source, "fail_effects", &reject)?
                .await
            {
                Err(Error::TaskFailed(failure)) => *failure,
                other => panic!("expected staged-effect operation failure, got {other:?}"),
            };
            let retained = ctx.call_entity::<_, i64>(&source, "get", ())?.await?;
            assert_eq!(retained, commit.amount);
            Ok(Completion::Complete(failure))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client
            .start(
                &flow,
                (
                    source.clone(),
                    Effects {
                        target: committed_target.clone(),
                        child_id: committed_child.clone(),
                        amount: 21,
                        scheduled_time: None,
                    },
                    Effects {
                        target: rejected_target.clone(),
                        child_id: rejected_child.clone(),
                        amount: 999,
                        scheduled_time: None,
                    },
                ),
                start_options(),
            )
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, rejected_operation());
        assert_eq!(
            completed(&client, &Instance::<i64>::new(committed_child)).await,
            42
        );
        state(&client, &committed_target, json!(21)).await;
        state(&client, &source, json!(21)).await;
        // Observe an interval after the successful sibling actions have become durable.
        for _ in 0..10 {
            assert!(
                client
                    .get(&rejected_child, GetOptions::default())
                    .await
                    .unwrap()
                    .is_none(),
                "failed operations must not create their explicit child instance"
            );
            assert!(
                client
                    .query_entities::<Value>(EntityQueryOptions {
                        instance_id_prefix: Some(rejected_target.to_string()),
                        include_transient: true,
                        include_state: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .items
                    .is_empty(),
                "failed operations must not send staged entity signals"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    running.stop().await;
}

#[derive(Clone, Serialize, Deserialize)]
struct Transfer {
    from: EntityId,
    to: EntityId,
    amount: i64,
}

#[tokio::test(flavor = "multi_thread")]
async fn reversed_lock_sets_serialize_transfers_without_deadlock() {
    let client = Client::connect(connection()).await.unwrap();
    let prefix = Uuid::new_v4();
    let a = EntityId::new("e2e-transfer-account", format!("{prefix}-a")).unwrap();
    let b = EntityId::new("e2e-transfer-account", format!("{prefix}-b")).unwrap();
    let flow = OrchestrationRef::<Transfer, i64>::new("e2e-transfer-flow").unwrap();
    let mut worker = counter_worker("e2e-transfer-account", Counter::default());
    worker
        .register_orchestration(&flow, |ctx, transfer| async move {
            let locks = ctx
                .lock_entities(&[
                    transfer.from.clone(),
                    transfer.to.clone(),
                    transfer.from.clone(),
                ])?
                .await?;
            assert!(ctx.is_in_critical_section());
            let from = ctx
                .call_entity::<_, i64>(&transfer.from, "get", ())?
                .await?;
            let to = ctx.call_entity::<_, i64>(&transfer.to, "get", ())?.await?;
            assert_eq!(from + to, 200);
            assert!(from >= transfer.amount);
            let debit = ctx
                .call_entity::<_, i64>(&transfer.from, "add", -transfer.amount)?
                .await?;
            let credit = ctx
                .call_entity::<_, i64>(&transfer.to, "add", transfer.amount)?
                .await?;
            assert_eq!(debit + credit, 200);
            locks.release()?;
            assert!(!ctx.is_in_critical_section());
            Ok(Completion::Complete(debit + credit))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for id in [&a, &b] {
            client
                .signal_entity(id, "set", 100, SignalOptions::default())
                .await
                .unwrap();
            state(&client, id, json!(100)).await;
        }
        let starts = (0..12).map(|index| {
            let (from, to) = if index % 2 == 0 {
                (a.clone(), b.clone())
            } else {
                (b.clone(), a.clone())
            };
            client.start(
                &flow,
                Transfer {
                    from,
                    to,
                    amount: 1,
                },
                start_options(),
            )
        });
        let instances: Vec<_> = futures::future::join_all(starts)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        let totals = futures::future::join_all(
            instances
                .iter()
                .map(|instance| completed(&client, instance)),
        )
        .await;
        assert_eq!(totals, vec![200; 12]);
        for id in [&a, &b] {
            let metadata = metadata_until(&client, id, |metadata| {
                metadata.locked_by.is_none() && metadata.state == Payload::Present(json!(100))
            })
            .await;
            assert_eq!(metadata.backlog_queue_size, 0);
        }
    })
    .await;
    running.stop().await;
}

#[derive(Clone, Serialize, Deserialize)]
struct LockFlow {
    ids: Vec<EntityId>,
    owner: bool,
    explicit_release: bool,
}

fn locking_worker(name: &str, flow: &OrchestrationRef<LockFlow, Vec<i64>>) -> Worker {
    let mut worker = counter_worker(name, Counter::default());
    worker
        .register_orchestration(flow, |ctx, input| async move {
            ctx.set_custom_status("requesting")?;
            let locks = ctx.lock_entities(&input.ids)?.await?;
            ctx.set_custom_status("held")?;
            if input.owner {
                ctx.wait_for_event::<()>("unlock")?.await?;
            }
            let mut values = Vec::new();
            for id in &input.ids {
                values.push(ctx.call_entity::<_, i64>(id, "add", 1)?.await?);
            }
            if input.explicit_release {
                locks.release()?;
                ctx.set_custom_status("released")?;
                if input.owner {
                    ctx.wait_for_event::<()>("finish")?.await?;
                }
            }
            Ok(Completion::Complete(values))
        })
        .unwrap();
    worker
}

async fn lock_restart_case(explicit_release: bool) {
    let client = Client::connect(connection()).await.unwrap();
    let name = if explicit_release {
        "e2e-explicit-lock-restart"
    } else {
        "e2e-root-lock-restart"
    };
    let ids = vec![entity_id(name), entity_id(name)];
    let flow = OrchestrationRef::<LockFlow, Vec<i64>>::new(name).unwrap();
    let mut running = RunningWorker::start(locking_worker(name, &flow));
    let (owner, contender) = supervised(&mut running, async {
        for id in &ids {
            client
                .signal_entity(id, "set", 100, SignalOptions::default())
                .await
                .unwrap();
            state(&client, id, json!(100)).await;
        }
        let owner = client
            .start(
                &flow,
                LockFlow {
                    ids: ids.clone(),
                    owner: true,
                    explicit_release,
                },
                start_options(),
            )
            .await
            .unwrap();
        status(&client, owner.id(), "held").await;
        for id in &ids {
            metadata_until(&client, id, |metadata| {
                metadata.locked_by.as_ref() == Some(owner.id())
            })
            .await;
        }
        let contender = client
            .start(
                &flow,
                LockFlow {
                    ids: ids.iter().rev().cloned().collect(),
                    owner: false,
                    explicit_release,
                },
                start_options(),
            )
            .await
            .unwrap();
        status(&client, contender.id(), "requesting").await;
        let first_lock = ids.iter().min().unwrap();
        metadata_until(&client, first_lock, |metadata| {
            metadata.locked_by.as_ref() == Some(owner.id()) && metadata.backlog_queue_size > 0
        })
        .await;
        let cleanup = client
            .clean_entity_storage(EntityCleanupOptions {
                remove_empty_entities: false,
                release_orphaned_locks: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(cleanup.empty_entities_removed, 0);
        assert_eq!(
            cleanup.orphaned_locks_released, 0,
            "a suspended root still owns its locks"
        );
        assert_eq!(cleanup.continuation, None);
        (owner, contender)
    })
    .await;
    running.stop().await;

    for id in &ids {
        let metadata = client
            .get_entity::<Value>(id, EntityGetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            metadata.locked_by.as_ref(),
            Some(owner.id()),
            "stopping the worker must not release a suspended root's entity locks"
        );
        assert_eq!(metadata.state, Payload::Present(json!(100)));
    }
    let mut restarted = RunningWorker::start(locking_worker(name, &flow));
    supervised(&mut restarted, async {
        for _ in 0..5 {
            let metadata = client
                .get(contender.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            assert!(!metadata.runtime_status.is_terminal());
            assert_eq!(
                metadata.custom_status,
                Payload::Present(json!("requesting"))
            );
            for id in &ids {
                let metadata = client
                    .get_entity::<Value>(id, EntityGetOptions::default())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(metadata.locked_by.as_ref(), Some(owner.id()));
                assert_eq!(metadata.state, Payload::Present(json!(100)));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        client
            .raise_event(owner.id(), "unlock", (), EventOptions::default())
            .await
            .unwrap();
        if explicit_release {
            status(&client, owner.id(), "released").await;
            assert_eq!(completed(&client, &contender).await, [102, 102]);
            let metadata = client
                .get(owner.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            assert!(
                !metadata.runtime_status.is_terminal(),
                "explicit release must let the contender run before the owner completes"
            );
            client
                .raise_event(owner.id(), "finish", (), EventOptions::default())
                .await
                .unwrap();
        } else {
            assert_eq!(completed(&client, &contender).await, [102, 102]);
        }
        assert_eq!(completed(&client, &owner).await, [101, 101]);
        for id in &ids {
            metadata_until(&client, id, |metadata| {
                metadata.locked_by.is_none() && metadata.state == Payload::Present(json!(102))
            })
            .await;
        }
    })
    .await;
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn locks_survive_worker_restart_until_explicit_release() {
    lock_restart_case(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn locks_survive_worker_restart_until_root_completion() {
    lock_restart_case(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduled_client_orchestrator_and_entity_signals_wait_until_deadline() {
    let client = Client::connect(connection()).await.unwrap();
    let source = entity_id("e2e-scheduled-counter");
    let client_target = entity_id("e2e-scheduled-counter");
    let flow_target = entity_id("e2e-scheduled-counter");
    let entity_target = entity_id("e2e-scheduled-counter");
    let child = OrchestrationRef::<i64, i64>::new("e2e-scheduled-entity-child").unwrap();
    let flow =
        OrchestrationRef::<(EntityId, EntityId, Effects), ()>::new("e2e-scheduled-entity-flow")
            .unwrap();
    let counter = Counter {
        child: Some(child.clone()),
        ..Default::default()
    };
    let observations = counter.observations.clone();
    let mut worker = counter_worker("e2e-scheduled-counter", counter);
    worker
        .register_orchestration(
            &child,
            |_, input| async move { Ok(Completion::Complete(input)) },
        )
        .unwrap();
    worker
        .register_orchestration(&flow, |ctx, (source, flow_target, effects)| async move {
            ctx.signal_entity_with_options(
                &flow_target,
                "add",
                11,
                EntitySignalOptions {
                    scheduled_time: effects.scheduled_time,
                },
            )?;
            let _: InstanceId = ctx.call_entity(&source, "effects", effects)?.await?;
            Ok(Completion::Complete(()))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let deadline = Utc::now() + chrono::Duration::seconds(4);
        client
            .signal_entity(
                &client_target,
                "add",
                5,
                SignalOptions {
                    scheduled_time: Some(deadline),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let instance = client
            .start(
                &flow,
                (
                    source,
                    flow_target.clone(),
                    Effects {
                        target: entity_target.clone(),
                        child_id: instance_id(),
                        amount: 7,
                        scheduled_time: Some(deadline),
                    },
                ),
                start_options(),
            )
            .await
            .unwrap();
        completed(&client, &instance).await;
        assert!(
            Utc::now() < deadline,
            "test did not observe the scheduled interval"
        );
        while Utc::now() < deadline {
            for id in [&client_target, &flow_target, &entity_target] {
                let metadata = client
                    .get_entity::<Value>(id, EntityGetOptions::default())
                    .await
                    .unwrap();
                if Utc::now() < deadline {
                    assert!(
                        metadata.is_none(),
                        "scheduled signal executed early for {id}"
                    );
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        for (id, value) in [(&client_target, 5), (&flow_target, 11), (&entity_target, 7)] {
            state(&client, id, json!(value)).await;
            let observations = observations.lock().unwrap();
            let observation = observations.get(id).unwrap();
            assert_eq!(observation.execution_times.len(), 1);
            assert!(
                observation.execution_times[0] >= deadline,
                "entity handler ran before its UTC deadline"
            );
        }
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_entity_response_fails_caller_without_stalling_worker() {
    let client = Client::connect(connection()).await.unwrap();
    let id = entity_id("e2e-oversized-entity");
    let flow =
        OrchestrationRef::<(EntityId, bool), Value>::new("e2e-oversized-entity-flow").unwrap();
    let mut worker = Worker::new(connection())
        .with_options(WorkerOptions {
            max_completion_bytes: 4096,
            ..Default::default()
        })
        .unwrap();
    worker
        .register_entity("e2e-oversized-entity", Counter::default())
        .unwrap();
    worker
        .register_orchestration(&flow, |ctx, (id, oversized)| async move {
            let operation = if oversized { "large_response" } else { "add" };
            let value = ctx.call_entity::<_, Value>(&id, operation, 1)?.await?;
            Ok(Completion::Complete(value))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client
            .start(&flow, (id.clone(), true), start_options())
            .await
            .unwrap();
        match client
            .wait(
                &instance,
                WaitOptions {
                    timeout: POLL_TIMEOUT,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        {
            Terminal::Failed { failure, .. } => {
                assert_eq!(failure.error_type, "EntityResponseTooLarge");
                assert!(failure.non_retriable);
                assert!(failure.message.contains("entity"));
            }
            other => panic!("oversized response must fail its caller durably, got {other:?}"),
        }
        let healthy = client
            .start(&flow, (id.clone(), false), start_options())
            .await
            .unwrap();
        assert_eq!(completed(&client, &healthy).await, json!(1));
        state(&client, &id, json!(1)).await;
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_reports_zero_for_deleted_entities_and_preserves_live_state() {
    let client = Client::connect(connection()).await.unwrap();
    let empty = entity_id("e2e-cleanup-counter");
    let live = entity_id("e2e-cleanup-counter");
    let flow =
        OrchestrationRef::<(EntityId, EntityId), ()>::new("e2e-cleanup-entity-flow").unwrap();
    let mut worker = counter_worker("e2e-cleanup-counter", Counter::default());
    worker
        .register_orchestration(&flow, |ctx, (empty, live)| async move {
            let _: Value = ctx.call_entity(&empty, "set", 1)?.await?;
            let _: Value = ctx.call_entity(&live, "set", 42)?.await?;
            let _: Value = ctx.call_entity(&empty, "delete", ())?.await?;
            Ok(Completion::Complete(()))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client
            .start(&flow, (empty.clone(), live.clone()), start_options())
            .await
            .unwrap();
        completed(&client, &instance).await;
        let before = client
            .query_entities::<Value>(EntityQueryOptions {
                instance_id_prefix: Some(empty.to_string()),
                include_state: true,
                include_transient: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            before.items.is_empty(),
            "the emulator eagerly removes the idle entity when its state is deleted"
        );
        let mut continuation = None;
        let mut tokens = BTreeSet::new();
        let mut removed = 0;
        loop {
            let result = client
                .clean_entity_storage(EntityCleanupOptions {
                    continuation,
                    remove_empty_entities: true,
                    release_orphaned_locks: false,
                    ..Default::default()
                })
                .await
                .unwrap();
            removed += result.empty_entities_removed;
            assert_eq!(result.orphaned_locks_released, 0);
            continuation = result.continuation;
            match &continuation {
                Some(token) => {
                    assert!(
                        tokens.insert(token.clone()),
                        "cleanup repeated a continuation"
                    );
                    assert!(tokens.len() < 20, "cleanup did not finish in bounded pages");
                }
                None => break,
            }
        }
        assert_eq!(
            removed, 0,
            "already deleted entities must not be counted again"
        );
        let after = client
            .query_entities::<Value>(EntityQueryOptions {
                instance_id_prefix: Some(empty.to_string()),
                include_transient: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(after.items.is_empty());
        state(&client, &live, json!(42)).await;
        let repeated = client
            .clean_entity_storage(EntityCleanupOptions {
                remove_empty_entities: true,
                release_orphaned_locks: false,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(repeated.empty_entities_removed, 0);
        assert_eq!(repeated.orphaned_locks_released, 0);
    })
    .await;
    running.stop().await;
}
