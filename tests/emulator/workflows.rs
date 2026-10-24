//! End-to-end workflow contracts against the real scheduler emulator.

use std::{
    collections::BTreeSet,
    fmt::Debug,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use durabletask::{
    ActivityRef, CancellationToken, Completion, Error, Instance, InstanceId, OrchestrationRef,
    Payload, TaskFailure, Worker,
    client::{
        Client, EventOptions, GetOptions, HistoryEvent, HistoryEventKind, HistoryOptions,
        InstanceMetadata, ListOptions, PurgeOptions, QueryOptions, ReasonOptions, RuntimeStatus,
        StartOptions, Terminal, WaitOptions,
    },
    orchestration::{ActivityOptions, ChildOptions, ContinueOptions, RaceResult, RetryPolicy},
};
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::sync::{Barrier, Notify};

use super::{RunningWorker, connection};

const TEST_TIMEOUT: Duration = Duration::from_secs(90);
const POLL_TIMEOUT: Duration = Duration::from_secs(30);

fn start_options() -> StartOptions {
    StartOptions {
        instance_id: Some(InstanceId::new(uuid::Uuid::new_v4().to_string()).unwrap()),
        ..Default::default()
    }
}

async fn supervised<F: Future>(running: &mut RunningWorker, test: F) -> F::Output {
    tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker stopped during test: {result:?}"),
        result = tokio::time::timeout(TEST_TIMEOUT, test) => result.expect("workflow test timed out"),
    }
}

async fn metadata_until(
    client: &Client,
    id: &InstanceId,
    predicate: impl Fn(&InstanceMetadata) -> bool,
) -> InstanceMetadata {
    tokio::time::timeout(POLL_TIMEOUT, async {
        loop {
            let metadata = client.get(id, GetOptions::default()).await.unwrap();
            if let Some(metadata) = metadata {
                if predicate(&metadata) {
                    return metadata;
                }
                assert!(
                    !metadata.runtime_status.is_terminal(),
                    "instance terminated before expected state: {metadata:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("persisted instance state did not become observable")
}

async fn status(client: &Client, id: &InstanceId, expected: &str) -> InstanceMetadata {
    metadata_until(client, id, |metadata| {
        metadata.custom_status == Payload::Present(json!(expected))
    })
    .await
}

async fn history(client: &Client, id: &InstanceId) -> Vec<HistoryEvent> {
    client.history(id, HistoryOptions::default()).await.unwrap()
}

async fn completed<O: DeserializeOwned + Debug>(client: &Client, instance: &Instance<O>) -> O {
    match client.wait(instance, WaitOptions::default()).await.unwrap() {
        Terminal::Completed {
            output: Payload::Present(output),
        } => output,
        other => panic!("expected completed workflow with output, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_preserves_input_and_supports_same_and_new_instance_ids() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-service-restart").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |_, input| async move {
            Ok(Completion::Complete(input + 1))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for new_instance_id in [false, true] {
            let original = client.start(&flow, 41, start_options()).await.unwrap();
            assert_eq!(completed(&client, &original).await, 42);
            let restarted = client
                .restart(
                    &original,
                    durabletask::client::RestartOptions {
                        new_instance_id,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(original.id() != restarted.id(), new_instance_id);
            assert_eq!(completed(&client, &restarted).await, 42);
            let events = history(&client, restarted.id()).await;
            assert!(events.iter().any(|event| matches!(&event.kind,
                HistoryEventKind::ExecutionStarted { task, .. }
                if task.input == Payload::Present(json!(41))
            )));
        }
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unversioned_and_versioned_registrations_with_the_same_name_both_dispatch() {
    let client = Client::connect(connection()).await.unwrap();
    let unversioned_flow = OrchestrationRef::<u32, u32>::new("e2e-mixed-version-flow").unwrap();
    let versioned_flow = unversioned_flow.clone().with_version("1.0").unwrap();
    let unversioned_activity = ActivityRef::<u32, u32>::new("e2e-mixed-version-activity").unwrap();
    let versioned_activity = unversioned_activity.clone().with_version("1.0").unwrap();
    let other_activity = unversioned_activity.clone().with_version("2.0").unwrap();
    let waiting_flow =
        OrchestrationRef::<u32, u32>::new("e2e-wait-for-versioned-activity").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_activity(
            &unversioned_activity,
            |_, input| async move { Ok(input + 1) },
        )
        .unwrap();
    worker
        .register_activity(&versioned_activity, |_, input| async move { Ok(input + 2) })
        .unwrap();
    for (flow, activity) in [
        (&unversioned_flow, unversioned_activity),
        (&versioned_flow, versioned_activity),
    ] {
        worker
            .register_orchestration(flow, move |context, input| {
                let activity = activity.clone();
                async move {
                    Ok(Completion::Complete(
                        context.call_activity(&activity, input)?.await?,
                    ))
                }
            })
            .unwrap();
    }
    let activity_to_wait_for = other_activity.clone();
    worker
        .register_orchestration(&waiting_flow, move |context, input| {
            let activity = activity_to_wait_for.clone();
            async move {
                Ok(Completion::Complete(
                    context.call_activity(&activity, input)?.await?,
                ))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for (flow, expected) in [(&unversioned_flow, 41), (&versioned_flow, 42)] {
            let instance = client.start(flow, 40, start_options()).await.unwrap();
            assert_eq!(
                client
                    .wait(
                        &instance,
                        WaitOptions {
                            timeout: Duration::from_secs(15),
                            ..Default::default()
                        }
                    )
                    .await
                    .unwrap(),
                Terminal::Completed {
                    output: Payload::Present(expected)
                },
            );
        }
        let other_flow = unversioned_flow.clone().with_version("2.0").unwrap();
        let pending = client
            .start(&other_flow, 40, start_options())
            .await
            .unwrap();
        let waiting = client
            .start(&waiting_flow, 40, start_options())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            client
                .get(pending.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap()
                .runtime_status,
            RuntimeStatus::Pending,
            "unregistered versions must not execute on the unversioned handler",
        );
        let mut other_worker = Worker::new(connection());
        other_worker
            .register_activity(&other_activity, |_, input| async move { Ok(input + 3) })
            .unwrap();
        other_worker
            .register_orchestration(&other_flow, |_, input| async move {
                Ok(Completion::Complete(input + 3))
            })
            .unwrap();
        let other_running = RunningWorker::start(other_worker);
        assert_eq!(completed(&client, &pending).await, 43);
        assert_eq!(completed(&client, &waiting).await, 43);
        other_running.stop().await;
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fanout_fanin_and_child_orchestration_persist_each_result_once() {
    let client = Client::connect(connection()).await.unwrap();
    let activity = ActivityRef::<u32, u32>::new("e2e-fanout-square").unwrap();
    let child = OrchestrationRef::<Vec<u32>, Vec<u32>>::new("e2e-fanout-child").unwrap();
    let parent = OrchestrationRef::<Vec<u32>, u32>::new("e2e-fanout-parent").unwrap();
    let child_id = InstanceId::new(uuid::Uuid::new_v4().to_string()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let rendezvous = Arc::new(Barrier::new(4));
    let mut worker = Worker::new(connection());
    let activity_calls = calls.clone();
    worker
        .register_activity(&activity, move |_, input| {
            let calls = activity_calls.clone();
            let rendezvous = rendezvous.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::timeout(POLL_TIMEOUT, rendezvous.wait())
                    .await
                    .map_err(|_| Error::Timeout)?;
                Ok(input * input)
            }
        })
        .unwrap();
    worker
        .register_orchestration(&child, move |ctx, inputs| {
            let activity = activity.clone();
            async move {
                let tasks = inputs
                    .into_iter()
                    .map(|input| ctx.call_activity(&activity, input))
                    .collect::<durabletask::Result<Vec<_>>>()?;
                Ok(Completion::Complete(ctx.join_all(tasks).await?))
            }
        })
        .unwrap();
    let child_ref = child.clone();
    let child_instance_id = child_id.clone();
    worker
        .register_orchestration(&parent, move |ctx, inputs| {
            let child = child_ref.clone();
            let child_id = child_instance_id.clone();
            async move {
                let values = ctx
                    .call_sub_orchestration(
                        &child,
                        inputs,
                        ChildOptions {
                            instance_id: Some(child_id),
                            ..Default::default()
                        },
                    )?
                    .await?;
                Ok(Completion::Complete(values.into_iter().sum()))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client
            .start(&parent, vec![4, 1, 3, 2], start_options())
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, 30);
        assert_eq!(
            completed(&client, &Instance::<Vec<u32>>::new(child_id.clone())).await,
            [16, 1, 9, 4],
            "fan-in preserves scheduling order, not completion order"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        let child_history = history(&client, &child_id).await;
        let scheduled: Vec<_> = child_history
            .iter()
            .enumerate()
            .filter(|(_, event)| matches!(event.kind, HistoryEventKind::TaskScheduled(_)))
            .map(|(index, _)| index)
            .collect();
        let finished: Vec<_> = child_history
            .iter()
            .enumerate()
            .filter(|(_, event)| matches!(event.kind, HistoryEventKind::TaskCompleted { .. }))
            .map(|(index, _)| index)
            .collect();
        assert_eq!(scheduled.len(), 4);
        assert_eq!(finished.len(), 4);
        assert!(scheduled.last().unwrap() < finished.first().unwrap());
        assert!(child_history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionStarted { parent: Some(parent), .. }
                if parent.instance.as_ref().is_some_and(|parent| &parent.instance_id == instance.id())
        )));
        assert!(history(&client, instance.id()).await.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::SubOrchestrationCreated { instance_id, task }
                if instance_id == &child_id && task.name == child.key().name()
        )));
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_activity_retries_use_persisted_backoff_timers() {
    let client = Client::connect(connection()).await.unwrap();
    let activity = ActivityRef::<u32, u32>::new("e2e-retry-activity").unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-retry-flow").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let attempts = calls.clone();
    let mut worker = Worker::new(connection());
    worker
        .register_activity(&activity, move |_, input| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if attempt < 3 {
                    Err(
                        TaskFailure::new("TransientTestFailure", format!("attempt {attempt}"))
                            .into(),
                    )
                } else {
                    Ok(input + attempt as u32)
                }
            }
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |ctx, input| {
            let activity = activity.clone();
            async move {
                let output = ctx
                    .call_activity_with_options(
                        &activity,
                        input,
                        ActivityOptions {
                            retry_policy: Some(RetryPolicy {
                                max_attempts: 4,
                                first_retry_interval: Duration::from_millis(180),
                                backoff_coefficient: 2.0,
                                max_retry_interval: Some(Duration::from_millis(300)),
                                retry_timeout: Some(Duration::from_secs(20)),
                            }),
                            ..Default::default()
                        },
                    )?
                    .await?;
                Ok(Completion::Complete(output))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, 39, start_options()).await.unwrap();
        assert_eq!(completed(&client, &instance).await, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let events = history(&client, instance.id()).await;
        let failures: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.kind {
                HistoryEventKind::TaskFailed { failure, .. } => Some(failure.message.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(failures, ["attempt 1", "attempt 2"]);
        let timers: Vec<_> = events
            .iter()
            .enumerate()
            .filter_map(|(index, event)| match event.kind {
                HistoryEventKind::TimerCreated { fire_at } => {
                    Some((index, event.event_id, fire_at))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            timers.len(),
            2,
            "each failed attempt needs a durable retry timer"
        );
        for ((index, id, deadline), delay_ms) in timers.into_iter().zip([180, 300]) {
            let replay_clock = events[..index]
                .iter()
                .rev()
                .find(|event| matches!(event.kind, HistoryEventKind::OrchestratorStarted))
                .unwrap()
                .timestamp;
            assert_eq!(
                deadline - replay_clock,
                chrono::Duration::milliseconds(delay_ms)
            );
            let fired_index = events
                .iter()
                .position(|event| {
                    matches!(
                        event.kind,
                        HistoryEventKind::TimerFired { timer_id, fire_at }
                            if timer_id == id && fire_at == deadline
                    )
                })
                .expect("retry timer firing was not persisted");
            assert!(fired_index > index);
            let next_attempt = events[fired_index + 1..]
                .iter()
                .find(|event| matches!(event.kind, HistoryEventKind::TaskScheduled(_)))
                .expect("timer did not schedule the next attempt");
            assert!(next_attempt.timestamp >= deadline);
        }
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::TaskScheduled(_)))
                .count(),
            3
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_timer_expires_at_recorded_deadline() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), (chrono::DateTime<Utc>, chrono::DateTime<Utc>)>::new(
        "e2e-timer-expiry",
    )
    .unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            let before = ctx.current_time();
            ctx.sleep(Duration::from_millis(400))?.await?;
            Ok(Completion::Complete((before, ctx.current_time())))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, (), start_options()).await.unwrap();
        let (before, after) = completed(&client, &instance).await;
        assert!(after - before >= chrono::Duration::milliseconds(400));
        let events = history(&client, instance.id()).await;
        let (id, deadline) = events
            .iter()
            .find_map(|event| match event.kind {
                HistoryEventKind::TimerCreated { fire_at } => Some((event.event_id, fire_at)),
                _ => None,
            })
            .expect("timer creation was not persisted");
        assert_eq!(deadline, before + chrono::Duration::milliseconds(400));
        assert!(events.iter().any(|event| matches!(
            event.kind,
            HistoryEventKind::TimerFired { timer_id, fire_at } if timer_id == id && fire_at == deadline
        )));
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn early_event_wins_and_canceled_timer_cannot_complete_again() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("e2e-event-wins").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            let deadline = ctx.current_time() + chrono::Duration::seconds(2);
            let event = ctx.wait_for_event::<u32>("answer")?;
            let timer = ctx.create_timer(deadline)?;
            ctx.set_custom_status("racing")?;
            let value = match ctx.race(event, timer).await? {
                RaceResult::Left { result, right } => {
                    let value = result?;
                    right.cancel()?;
                    assert!(matches!(right.await, Err(Error::Canceled)));
                    value
                }
                RaceResult::Right { .. } => panic!("timer beat the deliberately early event"),
            };
            ctx.set_custom_status("event-won")?;
            // Committed timers may still arrive from the service after local cancellation.
            ctx.create_timer(deadline + chrono::Duration::milliseconds(300))?
                .await?;
            Ok(Completion::Complete(value))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, (), start_options()).await.unwrap();
        status(&client, instance.id(), "racing").await;
        client
            .raise_event(instance.id(), "answer", 71, EventOptions::default())
            .await
            .unwrap();
        status(&client, instance.id(), "event-won").await;
        assert_eq!(completed(&client, &instance).await, 71);
        let events = history(&client, instance.id()).await;
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::TimerFired { .. }))
                .count(),
            2,
            "replay must tolerate the canceled committed timer's late firing"
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timer_wins_and_unsubscribed_event_waiter_cannot_steal_later_event() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("e2e-timer-wins").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            let event = ctx.wait_for_event::<u32>("answer")?;
            let timer = ctx.sleep(Duration::from_millis(300))?;
            match ctx.race(event, timer).await? {
                RaceResult::Right { left, result } => {
                    result?;
                    left.cancel()?;
                    assert!(matches!(left.await, Err(Error::Canceled)));
                }
                RaceResult::Left { .. } => panic!("an event arrived before the test sent one"),
            }
            ctx.set_custom_status("timer-won")?;
            let value = ctx.wait_for_event::<u32>("answer")?.await?;
            Ok(Completion::Complete(value))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, (), start_options()).await.unwrap();
        status(&client, instance.id(), "timer-won").await;
        client
            .raise_event(instance.id(), "answer", 93, EventOptions::default())
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, 93);
        assert_eq!(
            history(&client, instance.id())
                .await
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::EventRaised { .. }))
                .count(),
            1
        );
    })
    .await;
    running.stop().await;
}

fn carryover_worker(flow: &OrchestrationRef<u32, Vec<u32>>) -> Worker {
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(flow, |ctx, generation| async move {
            if generation == 0 {
                ctx.set_custom_status("before-continue")?;
                ctx.wait_for_event::<()>("advance")?.await?;
                return ctx.continue_as_new(
                    1,
                    ContinueOptions {
                        keep_unprocessed_events: true,
                        ..Default::default()
                    },
                );
            }
            assert_eq!(generation, 1);
            let mut values = Vec::new();
            for _ in 0..3 {
                values.push(ctx.wait_for_event::<u32>("item")?.await?);
            }
            Ok(Completion::Complete(values))
        })
        .unwrap();
    worker
}

#[tokio::test(flavor = "multi_thread")]
async fn continue_as_new_carries_buffered_and_worker_offline_events_in_order() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<u32, Vec<u32>>::new("e2e-continue-carryover").unwrap();
    let mut running = RunningWorker::start(carryover_worker(&flow));
    let (instance, first_execution) = supervised(&mut running, async {
        let instance = client.start(&flow, 0, start_options()).await.unwrap();
        let metadata = status(&client, instance.id(), "before-continue").await;
        client
            .raise_event(instance.id(), "item", 11, EventOptions::default())
            .await
            .unwrap();
        tokio::time::timeout(POLL_TIMEOUT, async {
            loop {
                if history(&client, instance.id()).await.iter().any(|event| {
                    matches!(
                        &event.kind,
                        HistoryEventKind::EventRaised { name, input }
                            if name == "item" && input == &Payload::Present(json!(11))
                    )
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("the first event was not persisted before worker shutdown");
        (instance, metadata.execution_id.expect("execution ID"))
    })
    .await;
    running.stop().await;
    client
        .raise_event(instance.id(), "advance", (), EventOptions::default())
        .await
        .unwrap();
    for value in [22, 33] {
        client
            .raise_event(instance.id(), "item", value, EventOptions::default())
            .await
            .unwrap();
    }
    let mut restarted = RunningWorker::start(carryover_worker(&flow));
    supervised(&mut restarted, async {
        assert_eq!(completed(&client, &instance).await, [11, 22, 33]);
        let metadata = client
            .get(instance.id(), GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(metadata.execution_id.as_ref().unwrap(), &first_execution);
        let current_history = history(&client, instance.id()).await;
        assert!(current_history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionStarted { task, instance: execution, .. }
                if task.input == Payload::Present(json!(1))
                    && execution.execution_id == metadata.execution_id
        )));
        assert!(!current_history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::EventRaised { name, .. } if name == "advance"
        )));
        let events: Vec<_> = current_history
            .into_iter()
            .filter_map(|event| match event.kind {
                HistoryEventKind::EventRaised { name, input } if name == "item" => Some(input),
                _ => None,
            })
            .collect();
        assert_eq!(
            events,
            [11, 22, 33].map(|value| Payload::Present(json!(value)))
        );
    })
    .await;
    restarted.stop().await;
}

fn restart_worker(
    flow: &OrchestrationRef<u32, u32>,
    activity: &ActivityRef<u32, u32>,
    calls: Arc<AtomicUsize>,
) -> Worker {
    let mut worker = Worker::new(connection());
    worker
        .register_activity(activity, move |_, input| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(input + 1) }
        })
        .unwrap();
    let activity = activity.clone();
    worker
        .register_orchestration(flow, move |ctx, input| {
            let activity = activity.clone();
            async move {
                let value = ctx.call_activity(&activity, input)?.await?;
                ctx.set_custom_status("persisted-wait")?;
                let increment = ctx.wait_for_event::<u32>("finish")?.await?;
                Ok(Completion::Complete(value + increment))
            }
        })
        .unwrap();
    worker
}

#[tokio::test(flavor = "multi_thread")]
async fn graceful_worker_restart_replays_persisted_results_without_repeating_side_effects() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-graceful-restart").unwrap();
    let activity = ActivityRef::<u32, u32>::new("e2e-graceful-increment").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut running = RunningWorker::start(restart_worker(&flow, &activity, calls.clone()));
    let (instance, execution) = supervised(&mut running, async {
        let instance = client.start(&flow, 40, start_options()).await.unwrap();
        let metadata = status(&client, instance.id(), "persisted-wait").await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(metadata.runtime_status, RuntimeStatus::Running);
        (instance, metadata.execution_id)
    })
    .await;
    running.stop().await;
    let persisted = client
        .get(instance.id(), GetOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        persisted.custom_status,
        Payload::Present(json!("persisted-wait"))
    );
    assert_eq!(persisted.execution_id, execution);
    client
        .raise_event(instance.id(), "finish", 1, EventOptions::default())
        .await
        .unwrap();
    let mut restarted = RunningWorker::start(restart_worker(&flow, &activity, calls.clone()));
    supervised(&mut restarted, async {
        assert_eq!(completed(&client, &instance).await, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            history(&client, instance.id())
                .await
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::TaskCompleted { .. }))
                .count(),
            1
        );
    })
    .await;
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suspended_instance_buffers_events_until_resume() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("e2e-suspend-resume").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            ctx.set_custom_status("waiting")?;
            Ok(Completion::Complete(
                ctx.wait_for_event::<u32>("finish")?.await?,
            ))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, (), start_options()).await.unwrap();
        status(&client, instance.id(), "waiting").await;
        client
            .suspend(
                instance.id(),
                ReasonOptions {
                    reason: Some("e2e pause".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        metadata_until(&client, instance.id(), |metadata| {
            metadata.runtime_status == RuntimeStatus::Suspended
        })
        .await;
        client
            .raise_event(instance.id(), "finish", 55, EventOptions::default())
            .await
            .unwrap();
        assert!(matches!(
            client
                .wait(
                    &instance,
                    WaitOptions {
                        timeout: Duration::from_millis(350),
                        ..Default::default()
                    }
                )
                .await,
            Err(Error::Timeout)
        ));
        let paused = client
            .get(instance.id(), GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(paused.runtime_status, RuntimeStatus::Suspended);
        client
            .resume(
                instance.id(),
                ReasonOptions {
                    reason: Some("e2e resume".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, 55);
        let events = history(&client, instance.id()).await;
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionSuspended { reason } if reason.as_deref() == Some("e2e pause")
        )));
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionResumed { reason } if reason.as_deref() == Some("e2e resume")
        )));
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn user_failure_and_panics_are_explicit_structured_terminal_failures() {
    let client = Client::connect(connection()).await.unwrap();
    let user_failure = OrchestrationRef::<(), ()>::new("e2e-user-failure").unwrap();
    let flow_panic = OrchestrationRef::<(), ()>::new("e2e-flow-panic").unwrap();
    let activity_panic_flow = OrchestrationRef::<(), ()>::new("e2e-activity-panic-flow").unwrap();
    let activity = ActivityRef::<(), ()>::new("e2e-panicking-activity").unwrap();
    let mut expected = TaskFailure::new("RejectedOrder", "explicit user failure").non_retriable();
    expected.inner = Some(Box::new(TaskFailure::new("Cause", "invalid state")));
    expected.properties.insert("attempt".into(), json!(7));
    let failure = expected.clone();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&user_failure, move |_, ()| {
            let failure = failure.clone();
            async move { Err(failure.into()) }
        })
        .unwrap();
    worker
        .register_orchestration(&flow_panic, |_, ()| async move {
            panic!("deliberate orchestration panic")
        })
        .unwrap();
    worker
        .register_activity(&activity, |_, ()| async move {
            panic!("deliberate activity panic")
        })
        .unwrap();
    worker
        .register_orchestration(&activity_panic_flow, move |ctx, ()| {
            let activity = activity.clone();
            async move {
                ctx.call_activity(&activity, ())?.await?;
                Ok(Completion::Complete(()))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for (flow, expected) in [
            (user_failure, expected),
            (
                flow_panic,
                TaskFailure::new("RustPanic", "deliberate orchestration panic").non_retriable(),
            ),
            (
                activity_panic_flow,
                TaskFailure::new("RustPanic", "deliberate activity panic").non_retriable(),
            ),
        ] {
            let instance = client.start(&flow, (), start_options()).await.unwrap();
            match client
                .wait(&instance, WaitOptions::default())
                .await
                .unwrap()
            {
                Terminal::Failed { failure } => assert_eq!(failure, expected),
                other => panic!("expected explicit terminal failure, got {other:?}"),
            }
            let metadata = client
                .get(instance.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(metadata.runtime_status, RuntimeStatus::Failed);
            assert_eq!(metadata.failure, Some(expected));
        }
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn client_wait_timeout_and_cancellation_do_not_terminate_workflow() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("e2e-client-wait-cancel").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            ctx.set_custom_status("waiting")?;
            Ok(Completion::Complete(
                ctx.wait_for_event::<u32>("finish")?.await?,
            ))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let instance = client.start(&flow, (), start_options()).await.unwrap();
        status(&client, instance.id(), "waiting").await;
        let outcome = client
            .wait(
                &instance,
                WaitOptions {
                    timeout: Duration::from_millis(150),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(outcome, Err(Error::Timeout)), "{outcome:?}");
        let cancellation = CancellationToken::new();
        let (outcome, ()) = tokio::join!(
            client.wait(
                &instance,
                WaitOptions {
                    cancellation: Some(cancellation.clone()),
                    ..Default::default()
                }
            ),
            async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                cancellation.cancel();
            }
        );
        assert!(matches!(outcome, Err(Error::Canceled)), "{outcome:?}");
        assert_eq!(
            client
                .get(instance.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap()
                .runtime_status,
            RuntimeStatus::Running
        );
        client
            .raise_event(instance.id(), "finish", 42, EventOptions::default())
            .await
            .unwrap();
        assert_eq!(completed(&client, &instance).await, 42);
        assert!(
            !history(&client, instance.id())
                .await
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::ExecutionTerminated { .. }))
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scheduled_start_remains_pending_and_does_not_execute_early() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), chrono::DateTime<Utc>>::new("e2e-scheduled-start").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, ()| async move {
            Ok(Completion::Complete(ctx.current_time()))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let scheduled = Utc::now() + chrono::Duration::seconds(3);
        let instance = client
            .start(
                &flow,
                (),
                StartOptions {
                    scheduled_start: Some(scheduled),
                    ..start_options()
                },
            )
            .await
            .unwrap();
        let pending = client
            .get(instance.id(), GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.runtime_status, RuntimeStatus::Pending);
        assert_eq!(pending.scheduled_start, Some(scheduled));
        let early = client
            .wait_for_start(
                instance.id(),
                WaitOptions {
                    timeout: Duration::from_millis(150),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(early, Err(Error::Timeout)), "{early:?}");
        let started = client
            .wait_for_start(instance.id(), WaitOptions::default())
            .await
            .unwrap();
        assert_ne!(started.runtime_status, RuntimeStatus::Pending);
        assert!(completed(&client, &instance).await >= scheduled);
        assert!(
            history(&client, instance.id())
                .await
                .iter()
                .any(|event| matches!(
                    event.kind,
                    HistoryEventKind::ExecutionStarted { scheduled_start, .. }
                        if scheduled_start == Some(scheduled)
                ))
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn distinct_orchestration_and_activity_versions_dispatch_to_matching_handlers() {
    let client = Client::connect(connection()).await.unwrap();
    let calls = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let mut worker = Worker::new(connection());
    let mut flows = Vec::new();
    for (index, version) in ["1.0", "2.0"].into_iter().enumerate() {
        let activity = ActivityRef::<u32, u32>::new("e2e-versioned-activity")
            .unwrap()
            .with_version(version)
            .unwrap();
        let flow = OrchestrationRef::<u32, (String, u32)>::new("e2e-versioned-flow")
            .unwrap()
            .with_version(version)
            .unwrap();
        let calls = calls[index].clone();
        worker
            .register_activity(&activity, move |_, input| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move { Ok(input + (index as u32 + 1) * 10) }
            })
            .unwrap();
        worker
            .register_orchestration(&flow, move |ctx, input| {
                let activity = activity.clone();
                async move {
                    let value = ctx.call_activity(&activity, input)?.await?;
                    Ok(Completion::Complete((ctx.version(), value)))
                }
            })
            .unwrap();
        flows.push(flow);
    }
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for (index, flow) in flows.iter().enumerate() {
            let instance = client.start(flow, 5, start_options()).await.unwrap();
            assert_eq!(
                completed(&client, &instance).await,
                (flow.key().version().to_owned(), 5 + (index as u32 + 1) * 10)
            );
            let metadata = client
                .get(instance.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(metadata.version.as_deref(), Some(flow.key().version()));
            assert!(
                history(&client, instance.id())
                    .await
                    .iter()
                    .any(|event| matches!(
                        &event.kind,
                        HistoryEventKind::TaskScheduled(task)
                            if task.version.as_deref() == Some(flow.key().version())
                    ))
            );
        }
        assert_eq!(
            calls.each_ref().map(|calls| calls.load(Ordering::SeqCst)),
            [1, 1]
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn management_get_history_projection_and_purge_preserve_contracts() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-management-history").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |ctx, input| async move {
            ctx.set_custom_status(json!({"processed": input}))?;
            Ok(Completion::Complete(input + 1))
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let options = StartOptions {
            tags: [("suite".into(), "management-history".into())].into(),
            ..start_options()
        };
        let expected_id = options.instance_id.clone().unwrap();
        let instance = client.start(&flow, 41, options).await.unwrap();
        assert_eq!(instance.id(), &expected_id);
        assert_eq!(completed(&client, &instance).await, 42);
        let metadata = client
            .get(instance.id(), GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.instance_id, expected_id);
        assert_eq!(metadata.name, flow.key().name());
        assert_eq!(metadata.runtime_status, RuntimeStatus::Completed);
        assert_eq!(metadata.decode_input::<u32>().unwrap(), Payload::Present(41));
        assert_eq!(metadata.decode_output::<u32>().unwrap(), Payload::Present(42));
        assert_eq!(metadata.custom_status, Payload::Present(json!({"processed": 41})));
        assert_eq!(metadata.tags.get("suite").map(String::as_str), Some("management-history"));
        assert!(metadata.created_at.is_some());
        assert!(metadata.updated_at >= metadata.created_at);
        let projected = client
            .get(
                instance.id(),
                GetOptions {
                    include_payloads: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(projected.input, Payload::NotRequested);
        assert_eq!(projected.output, Payload::NotRequested);
        assert_eq!(projected.custom_status, Payload::NotRequested);
        let events = history(&client, instance.id()).await;
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionStarted { task, instance: identity, .. }
                if task.input == Payload::Present(json!(41)) && &identity.instance_id == instance.id()
        )));
        assert!(events.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionCompleted { status: RuntimeStatus::Completed, result, failure: None }
                if result == &Payload::Present(json!(42))
        )));
        let projected = client
            .history(
                instance.id(),
                HistoryOptions {
                    include_payloads: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(projected.len(), events.len());
        assert!(projected.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::ExecutionStarted { task, .. } if task.input == Payload::NotRequested
        )));
        let limited = client
            .history(
                instance.id(),
                HistoryOptions {
                    max_events: 1,
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(limited, Err(Error::InvalidArgument(_))), "{limited:?}");
        let purged = client.purge(instance.id(), PurgeOptions::default()).await.unwrap();
        assert_eq!(purged.deleted_instances, 1);
        assert!(client.get(instance.id(), GetOptions::default()).await.unwrap().is_none());
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn query_and_list_expose_service_capabilities_without_silent_fallbacks() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-query-list").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(
            &flow,
            |_, input| async move { Ok(Completion::Complete(input)) },
        )
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        let started = Utc::now();
        let prefix = format!("e2e-query-{}-", uuid::Uuid::new_v4());
        let mut expected = BTreeSet::new();
        for input in 0..3 {
            let id = InstanceId::new(format!("{prefix}{input}")).unwrap();
            let instance = client
                .start(
                    &flow,
                    input,
                    StartOptions {
                        instance_id: Some(id.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(completed(&client, &instance).await, input);
            expected.insert(id);
        }
        let query_options = QueryOptions {
            statuses: vec![RuntimeStatus::Completed],
            instance_id_prefix: Some(prefix),
            include_payloads: true,
            page_size: 1,
            ..Default::default()
        };
        let list_options = ListOptions {
            statuses: vec![RuntimeStatus::Completed],
            completed_from: Some(started),
            page_size: 1,
            ..Default::default()
        };
        let query = client.query(query_options.clone()).await;
        let list = client.list(list_options.clone()).await;
        eprintln!("real emulator QueryInstances response: {query:?}");
        eprintln!("real emulator ListInstanceIds response: {list:?}");
        let mut page = query.expect("QueryInstances must report its actual capability");
        let mut found = BTreeSet::new();
        let mut exhausted = false;
        for _ in 0..10 {
            for item in page.items {
                assert_eq!(item.runtime_status, RuntimeStatus::Completed);
                assert_eq!(item.name, flow.key().name());
                assert!(matches!(item.input, Payload::Present(_)));
                assert_eq!(item.output, item.input);
                assert!(found.insert(item.instance_id), "duplicate query result");
            }
            let Some(continuation) = page.continuation else {
                exhausted = true;
                break;
            };
            page = client
                .query(QueryOptions {
                    continuation: Some(continuation),
                    ..query_options.clone()
                })
                .await
                .unwrap();
        }
        assert!(exhausted, "query pagination did not terminate");
        assert_eq!(found, expected);
        let mut page = list.expect("ListInstanceIds must report its actual capability");
        let mut found = BTreeSet::new();
        let mut exhausted = false;
        for _ in 0..20 {
            for id in page.items {
                assert!(found.insert(id), "duplicate list result");
            }
            let Some(continuation) = page.continuation else {
                exhausted = true;
                break;
            };
            page = client
                .list(ListOptions {
                    continuation: Some(continuation),
                    ..list_options.clone()
                })
                .await
                .unwrap();
        }
        assert!(exhausted, "list pagination did not terminate");
        assert!(
            expected.is_subset(&found),
            "list omitted created instances: {found:?}"
        );
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn abrupt_worker_abort_redelivers_activity_with_same_durable_task_identity() {
    let client = Client::connect(connection()).await.unwrap();
    let activity = ActivityRef::<u32, u32>::new("e2e-abort-redelivery-activity").unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("e2e-abort-redelivery-flow").unwrap();
    let identities = Arc::new(Mutex::new(Vec::new()));
    let began = Arc::new(Notify::new());
    let make_worker = || {
        let mut worker = Worker::new(connection());
        let identities = identities.clone();
        let began = began.clone();
        worker
            .register_activity(&activity, move |ctx, input| {
                let first = {
                    let mut identities = identities.lock().unwrap();
                    identities.push((ctx.instance_id, ctx.execution_id, ctx.task_id));
                    identities.len() == 1
                };
                let began = began.clone();
                async move {
                    if first {
                        began.notify_one();
                        tokio::time::sleep(Duration::from_secs(80)).await;
                        return Err(TaskFailure::new(
                            "AbortDidNotCancelActivity",
                            "first activity continued after worker abort",
                        )
                        .into());
                    }
                    Ok(input + 1)
                }
            })
            .unwrap();
        let activity = activity.clone();
        worker
            .register_orchestration(&flow, move |ctx, input| {
                let activity = activity.clone();
                async move {
                    Ok(Completion::Complete(
                        ctx.call_activity(&activity, input)?.await?,
                    ))
                }
            })
            .unwrap();
        worker
    };
    let mut running = RunningWorker::start(make_worker());
    let instance = supervised(&mut running, async {
        let instance = client.start(&flow, 41, start_options()).await.unwrap();
        tokio::time::timeout(POLL_TIMEOUT, began.notified())
            .await
            .expect("activity did not start before simulated worker crash");
        instance
    })
    .await;
    let task = running.task.take().unwrap();
    task.abort();
    assert!(
        tokio::time::timeout(POLL_TIMEOUT, task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    drop(running);
    let mut restarted = RunningWorker::start(make_worker());
    supervised(&mut restarted, async {
        assert_eq!(completed(&client, &instance).await, 42);
        {
            let identities = identities.lock().unwrap();
            assert!(identities.len() >= 2, "activity was not redelivered");
            assert!(identities.iter().all(|identity| identity == &identities[0]));
            assert_eq!(&identities[0].0, instance.id());
        }
        let events = history(&client, instance.id()).await;
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::TaskScheduled(_)))
                .count(),
            1,
            "redelivery is not a newly scheduled activity"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.kind, HistoryEventKind::TaskCompleted { .. }))
                .count(),
            1
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::TaskFailed { .. }))
        );
    })
    .await;
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_activity_output_and_failure_are_non_retriable_and_worker_stays_healthy() {
    let client = Client::connect(connection()).await.unwrap();
    let activity = ActivityRef::<u8, String>::new("e2e-oversized-activity").unwrap();
    let flow = OrchestrationRef::<u8, String>::new("e2e-oversized-activity-flow").unwrap();
    let calls = Arc::new(Mutex::new([0; 3]));
    let activity_calls = calls.clone();
    let mut worker = Worker::new(connection())
        .with_options(durabletask::WorkerOptions {
            max_completion_bytes: 1024,
            ..Default::default()
        })
        .unwrap();
    worker
        .register_activity(&activity, move |_, mode| {
            activity_calls.lock().unwrap()[usize::from(mode)] += 1;
            async move {
                match mode {
                    0 => Ok("small activity still works".into()),
                    1 => Ok("x".repeat(5000)),
                    2 => Err(TaskFailure::new("OversizedUserFailure", "y".repeat(5000)).into()),
                    _ => unreachable!(),
                }
            }
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |ctx, mode| {
            let activity = activity.clone();
            async move {
                let output = ctx
                    .call_activity_with_options(
                        &activity,
                        mode,
                        ActivityOptions {
                            retry_policy: Some(RetryPolicy::new(3, Duration::from_millis(200))?),
                            ..Default::default()
                        },
                    )?
                    .await?;
                Ok(Completion::Complete(output))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    supervised(&mut running, async {
        for mode in [1, 2] {
            let instance = client.start(&flow, mode, start_options()).await.unwrap();
            match client
                .wait(&instance, WaitOptions::default())
                .await
                .unwrap()
            {
                Terminal::Failed { failure } => {
                    assert_eq!(failure.error_type, "ActivityResponseTooLarge");
                    assert!(failure.non_retriable);
                }
                other => panic!("oversized activity must fail durably, got {other:?}"),
            }
            let events = history(&client, instance.id()).await;
            let scheduled_id = events
                .iter()
                .find(|event| matches!(event.kind, HistoryEventKind::TaskScheduled(_)))
                .expect("activity scheduling history")
                .event_id;
            assert!(events.iter().any(|event| matches!(
                &event.kind,
                HistoryEventKind::TaskFailed { task_scheduled_id, failure }
                    if *task_scheduled_id == scheduled_id
                        && failure.error_type == "ActivityResponseTooLarge"
                        && failure.non_retriable
            )));
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event.kind, HistoryEventKind::TimerCreated { .. }))
            );
            let healthy = client.start(&flow, 0, start_options()).await.unwrap();
            assert_eq!(
                completed(&client, &healthy).await,
                "small activity still works"
            );
        }
        assert_eq!(*calls.lock().unwrap(), [2, 1, 1]);
    })
    .await;
    running.stop().await;
}
