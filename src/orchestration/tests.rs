use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures::FutureExt;

use super::*;
use crate::{TaskFailure, types::timestamp};
use proto::{
    history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    send_entity_message_action::EntityMessageType as EntityMessage,
};

mod conformance;

fn time(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + seconds, 0).unwrap()
}

fn event(id: i32, kind: Event) -> proto::HistoryEvent {
    proto::HistoryEvent {
        event_id: id,
        timestamp: Some(timestamp(time(0))),
        event_type: Some(kind),
    }
}

fn turn(seconds: i64) -> proto::HistoryEvent {
    proto::HistoryEvent {
        timestamp: Some(timestamp(time(seconds))),
        ..event(-1, Event::OrchestratorStarted(Default::default()))
    }
}

fn start() -> Vec<proto::HistoryEvent> {
    vec![
        turn(0),
        event(
            0,
            Event::ExecutionStarted(proto::ExecutionStartedEvent {
                name: "workflow".into(),
                input: Some("null".into()),
                orchestration_instance: Some(proto::OrchestrationInstance {
                    instance_id: "instance".into(),
                    execution_id: Some("execution".into()),
                }),
                ..Default::default()
            }),
        ),
    ]
}

fn request(
    past_events: Vec<proto::HistoryEvent>,
    new_events: Vec<proto::HistoryEvent>,
) -> proto::OrchestratorRequest {
    proto::OrchestratorRequest {
        instance_id: "instance".into(),
        execution_id: Some("execution".into()),
        past_events,
        new_events,
        ..Default::default()
    }
}

fn workflow<F, Fut>(f: F) -> OrchestrationFactory
where
    F: Fn(OrchestrationContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Completion<Option<String>>>> + 'static,
{
    Arc::new(move |context, _| f(context).boxed_local())
}

#[test]
fn rejects_pending_non_durable_futures() {
    let factory = workflow(|_| async {
        futures::future::pending::<()>().await;
        Ok(Completion::Complete(None))
    });
    assert!(matches!(
        replay(&request(vec![], start()), &factory),
        Err(Error::NonDeterminism(_))
    ));
}

#[test]
fn unobserved_work_does_not_mask_a_non_durable_await() {
    let factory = workflow(|context| async move {
        let activity = ActivityRef::<(), ()>::new("unobserved").unwrap();
        let _unobserved = context.call_activity(&activity, ())?;
        futures::future::pending::<()>().await;
        Ok(Completion::Complete(None))
    });
    assert!(matches!(
        replay(&request(vec![], start()), &factory),
        Err(Error::NonDeterminism(_))
    ));
}

fn schedule(id: i32, name: &str, input: &str) -> proto::HistoryEvent {
    event(
        id,
        Event::TaskScheduled(proto::TaskScheduledEvent {
            name: name.into(),
            input: Some(input.into()),
            ..Default::default()
        }),
    )
}

fn completed(id: i32, output: &str) -> proto::HistoryEvent {
    event(
        -1,
        Event::TaskCompleted(proto::TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(output.into()),
        }),
    )
}

fn failed(id: i32, non_retriable: bool) -> proto::HistoryEvent {
    let mut failure = TaskFailure::new("TestFailure", "attempt failed");
    failure.non_retriable = non_retriable;
    event(
        -1,
        Event::TaskFailed(proto::TaskFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(failure.into_proto()),
        }),
    )
}

fn timer_created(id: i32, deadline: i64) -> proto::HistoryEvent {
    event(
        id,
        Event::TimerCreated(proto::TimerCreatedEvent {
            fire_at: Some(timestamp(time(deadline))),
        }),
    )
}

fn timer_fired(id: i32, deadline: i64) -> proto::HistoryEvent {
    event(
        -1,
        Event::TimerFired(proto::TimerFiredEvent {
            timer_id: id,
            fire_at: Some(timestamp(time(deadline))),
        }),
    )
}

fn raised(name: &str, input: &str) -> proto::HistoryEvent {
    event(
        -1,
        Event::EventRaised(proto::EventRaisedEvent {
            name: name.into(),
            input: Some(input.into()),
        }),
    )
}

fn terminal(response: &proto::OrchestratorResponse) -> &proto::CompleteOrchestrationAction {
    response
        .actions
        .iter()
        .find_map(|action| match &action.orchestrator_action_type {
            Some(Action::CompleteOrchestration(completed)) => Some(completed),
            _ => None,
        })
        .expect("expected a terminal action")
}

fn activity() -> ActivityRef<i32, i32> {
    ActivityRef::new("work").unwrap()
}

#[test]
fn eager_scheduling_does_not_depend_on_awaiting() {
    let f = workflow(|ctx| async move {
        let _second = ctx.call_activity(&activity(), 20)?;
        let first = ctx.call_activity(&activity(), 10)?;
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(Some(first.await?.to_string())))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 2);
    for (id, expected) in [(0, "20"), (1, "10")] {
        assert_eq!(response.actions[id].id, id as i32);
        assert!(matches!(
            &response.actions[id].orchestrator_action_type,
            Some(Action::ScheduleTask(a)) if a.input.as_deref() == Some(expected)
        ));
    }
}

#[test]
fn activity_replay_returns_completion_without_rescheduling() {
    let f = workflow(|ctx| async move {
        let value = ctx.call_activity(&activity(), 7)?.await?;
        Ok(Completion::Complete(Some(value.to_string())))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(initial.actions.len(), 1);
    let mut past = start();
    past.push(schedule(0, "work", "7"));
    let response = replay(&request(past, vec![turn(5), completed(0, "42")]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 1);
    assert_eq!(terminal(&response).result.as_deref(), Some("42"));
}

#[test]
fn each_event_drains_continuations_before_next_history_event() {
    let f = workflow(|ctx| async move {
        let first = ctx.call_activity(&activity(), 1)?.await?;
        let second = ctx.call_activity(&activity(), first)?.await?;
        Ok(Completion::Complete(Some(second.to_string())))
    });
    let mut past = start();
    past.extend([
        schedule(0, "work", "1"),
        completed(0, "2"),
        schedule(1, "work", "2"),
    ]);
    let response = replay(&request(past, vec![completed(1, "3")]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).result.as_deref(), Some("3"));
}

#[test]
fn changed_activity_name_version_input_and_id_fail_replay() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity().with_version("v1")?, 7)?
            .await?;
        Ok(Completion::Complete(None))
    });
    for (id, name, version, input) in [
        (0, "other", "v1", "7"),
        (0, "work", "v2", "7"),
        (0, "work", "v1", "8"),
        (1, "work", "v1", "7"),
    ] {
        let marker = event(
            id,
            Event::TaskScheduled(proto::TaskScheduledEvent {
                name: name.into(),
                version: Some(version.into()),
                input: Some(input.into()),
                ..Default::default()
            }),
        );
        let error = replay(&request(start(), vec![marker]), &f).unwrap_err();
        assert!(matches!(error, Error::NonDeterminism(_)), "{error}");
    }
}

#[test]
fn unexpected_or_wrong_kind_completion_is_not_ignored() {
    let f = workflow(|ctx| async move {
        ctx.create_timer(time(10))?.await?;
        Ok(Completion::Complete(None))
    });
    for id in [0, 9] {
        let error = replay(&request(start(), vec![completed(id, "1")]), &f).unwrap_err();
        assert!(matches!(error, Error::NonDeterminism(_)));
    }
}

#[test]
fn completion_before_schedule_and_conflicting_duplicate_are_protocol_errors() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity(), 1)?.await?;
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let error = replay(&request(start(), vec![completed(0, "1")]), &f).unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let error = replay(
        &request(past, vec![completed(0, "1"), completed(0, "2")]),
        &f,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
}

#[test]
fn identical_duplicate_activity_completion_is_idempotent() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity(), 1)?.await?;
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    assert!(
        replay(
            &request(past, vec![completed(0, "2"), completed(0, "2")]),
            &f
        )
        .unwrap()
        .actions
        .is_empty()
    );
}

#[test]
fn replay_clock_uuid_and_replay_flag_follow_processed_markers() {
    let observations = Arc::new(Mutex::new(Vec::new()));
    let observed = observations.clone();
    let f = workflow(move |ctx| {
        let observed = observed.clone();
        async move {
            observed.lock().unwrap().push((
                ctx.current_time(),
                ctx.is_replaying(),
                ctx.new_uuid()?,
            ));
            ctx.create_timer(time(10))?.await?;
            observed.lock().unwrap().push((
                ctx.current_time(),
                ctx.is_replaying(),
                ctx.new_uuid()?,
            ));
            Ok(Completion::Complete(None))
        }
    });
    let mut past = start();
    past.push(timer_created(0, 10));
    let req = request(past, vec![turn(10), timer_fired(0, 10)]);
    replay(&req, &f).unwrap();
    replay(&req, &f).unwrap();
    let observations = observations.lock().unwrap();
    assert_eq!(observations[0], observations[2]);
    assert_eq!(observations[1], observations[3]);
    assert_eq!(observations[0].0, time(0));
    assert_eq!(observations[1].0, time(10));
    assert!(observations[0].1);
    assert!(!observations[1].1);
    assert_ne!(observations[0].2, observations[1].2);
}

#[test]
fn malformed_or_regressing_clock_is_rejected() {
    let f = workflow(|ctx| async move {
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let error = replay(&request(start(), vec![turn(-1)]), &f).unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
    let mut marker = turn(1);
    marker.timestamp = None;
    let error = replay(&request(start(), vec![marker]), &f).unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
}

#[test]
fn custom_status_is_rebuilt_from_workflow_state() {
    let f = workflow(|ctx| async move {
        ctx.set_custom_status(serde_json::json!({"stage": 1}))?;
        ctx.call_activity(&activity(), 1)?.await?;
        ctx.set_custom_status(serde_json::json!({"stage": 2}))?;
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(initial.custom_status.as_deref(), Some("{\"stage\":1}"));
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(&request(past, vec![completed(0, "1")]), &f).unwrap();
    assert_eq!(response.custom_status.as_deref(), Some("{\"stage\":2}"));
}

#[test]
fn timer_deadline_mismatch_is_nondeterminism() {
    let f = workflow(|ctx| async move {
        ctx.create_timer(time(10))?.await?;
        Ok(Completion::Complete(None))
    });
    let error = replay(&request(start(), vec![timer_created(0, 11)]), &f).unwrap_err();
    assert!(matches!(error, Error::NonDeterminism(_)));
    let mut past = start();
    past.push(timer_created(0, 10));
    let error = replay(&request(past, vec![timer_fired(0, 11)]), &f).unwrap_err();
    assert!(matches!(error, Error::NonDeterminism(_)));
}

fn retry_workflow(await_immediately: bool) -> OrchestrationFactory {
    workflow(move |ctx| async move {
        let task = ctx.call_activity_with_options(
            &activity(),
            1,
            ActivityOptions {
                retry_policy: Some(RetryPolicy::new(3, Duration::from_secs(5))?),
                ..Default::default()
            },
        )?;
        if !await_immediately {
            ctx.wait_for_event::<()>("release")?.await?;
        }
        Ok(Completion::Complete(Some(task.await?.to_string())))
    })
}

#[test]
fn retries_progress_before_the_logical_task_is_awaited() {
    let f = retry_workflow(false);
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(&request(past.clone(), vec![failed(0, false)]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 1);
    assert!(matches!(
        &response.actions[0].orchestrator_action_type,
        Some(Action::CreateTimer(a)) if a.fire_at == Some(timestamp(time(5)))
    ));
    past.extend([failed(0, false), timer_created(1, 5)]);
    let response = replay(&request(past.clone(), vec![turn(5), timer_fired(1, 5)]), &f).unwrap();
    assert_eq!(response.actions[0].id, 2);
    assert!(matches!(
        &response.actions[0].orchestrator_action_type,
        Some(Action::ScheduleTask(_))
    ));
    past.extend([turn(5), timer_fired(1, 5), schedule(2, "work", "1")]);
    let response = replay(
        &request(past, vec![completed(2, "8"), raised("release", "null")]),
        &f,
    )
    .unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).result.as_deref(), Some("8"));
}

#[test]
fn retry_max_attempts_and_non_retriable_failures_are_preserved() {
    let f = retry_workflow(true);
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(&request(past.clone(), vec![failed(0, true)]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(
        terminal(&response)
            .failure_details
            .as_ref()
            .unwrap()
            .error_type,
        "TestFailure"
    );
    past.extend([
        failed(0, false),
        timer_created(1, 5),
        turn(5),
        timer_fired(1, 5),
        schedule(2, "work", "1"),
        failed(2, false),
        timer_created(3, 10),
        turn(10),
        timer_fired(3, 10),
        schedule(4, "work", "1"),
    ]);
    let response = replay(&request(past, vec![failed(4, false)]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).orchestration_status, 3);
}

#[test]
fn retry_backoff_is_capped_and_timeout_does_not_schedule_late_attempt() {
    let f = workflow(|ctx| async move {
        let mut policy = RetryPolicy::new(5, Duration::from_secs(3))?;
        policy.backoff_coefficient = 4.0;
        policy.max_retry_interval = Some(Duration::from_secs(7));
        policy.retry_timeout = Some(Duration::from_secs(12));
        ctx.call_activity_with_options(
            &activity(),
            1,
            ActivityOptions {
                retry_policy: Some(policy),
                ..Default::default()
            },
        )?
        .await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.extend([
        schedule(0, "work", "1"),
        failed(0, false),
        timer_created(1, 3),
        turn(3),
        timer_fired(1, 3),
        schedule(2, "work", "1"),
    ]);
    let response = replay(&request(past.clone(), vec![failed(2, false)]), &f).unwrap();
    assert!(matches!(
        &response.actions[0].orchestrator_action_type,
        Some(Action::CreateTimer(a)) if a.fire_at == Some(timestamp(time(10)))
    ));
    past.extend([
        failed(2, false),
        timer_created(3, 10),
        turn(10),
        timer_fired(3, 10),
        schedule(4, "work", "1"),
    ]);
    let response = replay(&request(past, vec![failed(4, false)]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).orchestration_status, 3);
}

#[test]
fn fanout_join_preserves_input_order() {
    let f = workflow(|ctx| async move {
        let tasks = (0..3)
            .map(|value| ctx.call_activity(&activity(), value))
            .collect::<Result<Vec<_>>>()?;
        let result = ctx.join_all(tasks).await?;
        Ok(Completion::Complete(Some(serde_json::to_string(&result)?)))
    });
    let mut past = start();
    past.extend((0..3).map(|id| schedule(id, "work", &id.to_string())));
    let response = replay(
        &request(
            past,
            vec![completed(2, "30"), completed(0, "10"), completed(1, "20")],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("[10,20,30]"));
}

#[test]
fn race_uses_history_order_when_both_tasks_are_already_ready() {
    let f = workflow(|ctx| async move {
        let left = ctx.call_activity(&activity(), 1)?;
        let right = ctx.call_activity(&activity(), 2)?;
        ctx.wait_for_event::<()>("release")?.await?;
        let result = match ctx.race(left, right).await? {
            RaceResult::Left { result, right } => {
                format!("left:{}:{}", result?, right.await?)
            }
            RaceResult::Right { left, result } => {
                format!("right:{}:{}", result?, left.await?)
            }
        };
        Ok(Completion::Complete(Some(serde_json::to_string(&result)?)))
    });
    let mut past = start();
    past.extend([schedule(0, "work", "1"), schedule(1, "work", "2")]);
    let response = replay(
        &request(
            past,
            vec![
                completed(1, "20"),
                completed(0, "10"),
                raised("release", "null"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(
        terminal(&response).result.as_deref(),
        Some("\"right:20:10\"")
    );
}

#[test]
fn race_failure_wins_and_retains_loser() {
    let f = workflow(|ctx| async move {
        let left = ctx.call_activity(&activity(), 1)?;
        let right = ctx.call_activity(&activity(), 2)?;
        let winner = ctx.race(left, right).await?;
        match winner {
            RaceResult::Right { left, result } => {
                assert!(matches!(result, Err(Error::TaskFailed(_))));
                let output = left.await?;
                Ok(Completion::Complete(Some(output.to_string())))
            }
            RaceResult::Left { .. } => panic!("wrong race winner"),
        }
    });
    let mut past = start();
    past.extend([schedule(0, "work", "1"), schedule(1, "work", "2")]);
    let response = replay(
        &request(past, vec![failed(1, false), completed(0, "12")]),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("12"));
}

#[test]
fn nested_join_race_uses_final_child_completion_order() {
    let f = workflow(|ctx| async move {
        let a = ctx.call_activity(&activity(), 1)?;
        let b = ctx.call_activity(&activity(), 2)?;
        let c = ctx.call_activity(&activity(), 3)?;
        ctx.wait_for_event::<()>("release")?.await?;
        let joined = ctx.join_all(vec![a, b]);
        let result = match ctx.race(joined, c).await? {
            RaceResult::Left { result, .. } => result?.len(),
            RaceResult::Right { result, .. } => result? as usize,
        };
        Ok(Completion::Complete(Some(result.to_string())))
    });
    let mut past = start();
    past.extend([
        schedule(0, "work", "1"),
        schedule(1, "work", "2"),
        schedule(2, "work", "3"),
    ]);
    let response = replay(
        &request(
            past,
            vec![
                completed(0, "10"),
                completed(2, "30"),
                completed(1, "20"),
                raised("release", "null"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("30"));
}

#[test]
fn early_events_are_fifo_and_identical_events_are_not_deduplicated() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity(), 1)?.await?;
        let mut values = Vec::new();
        for _ in 0..3 {
            values.push(ctx.wait_for_event::<i32>("MESSAGE")?.await?);
        }
        Ok(Completion::Complete(Some(serde_json::to_string(&values)?)))
    });
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(
        &request(
            past,
            vec![
                raised("message", "2"),
                raised("Message", "1"),
                raised("message", "1"),
                completed(0, "0"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("[2,1,1]"));
}

#[test]
fn simultaneous_live_waiters_use_dotnet_lifo_matching() {
    let f = workflow(|ctx| async move {
        let first = ctx.wait_for_event::<i32>("item")?;
        let second = ctx.wait_for_event::<i32>("ITEM")?;
        let result = ctx.join_all(vec![first, second]).await?;
        Ok(Completion::Complete(Some(serde_json::to_string(&result)?)))
    });
    let response = replay(
        &request(start(), vec![raised("item", "1"), raised("item", "2")]),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("[2,1]"));
}

#[test]
fn event_cancellation_unsubscribes_without_consuming_next_event() {
    let f = workflow(|ctx| async move {
        let waiter = ctx.wait_for_event::<i32>("item")?;
        waiter.cancel()?;
        assert!(matches!(waiter.await, Err(Error::Canceled)));
        let result = ctx.wait_for_event::<i32>("item")?.await?;
        Ok(Completion::Complete(Some(result.to_string())))
    });
    let response = replay(&request(start(), vec![raised("item", "9")]), &f).unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("9"));
    assert_eq!(response.actions[0].id, 0);
}

#[test]
fn cancel_uncommitted_timer_suppresses_action_but_does_not_reuse_id() {
    let f = workflow(|ctx| async move {
        let timer = ctx.create_timer(time(10))?;
        timer.cancel()?;
        assert!(matches!(timer.await, Err(Error::Canceled)));
        ctx.call_activity(&activity(), 1)?.await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 1);
}

#[test]
fn canceled_committed_timer_tolerates_late_firing() {
    let f = workflow(|ctx| async move {
        let timer = ctx.create_timer(time(10))?;
        ctx.wait_for_event::<()>("cancel")?.await?;
        timer.cancel()?;
        ctx.wait_for_event::<()>("finish")?.await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.push(timer_created(0, 10));
    let response = replay(
        &request(
            past,
            vec![
                raised("cancel", "null"),
                turn(10),
                timer_fired(0, 10),
                raised("finish", "null"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).orchestration_status, 1);
}

#[test]
fn cancel_retry_does_not_cancel_committed_activity_or_schedule_another_attempt() {
    let f = workflow(|ctx| async move {
        let retry = ctx.call_activity_with_options(
            &activity(),
            1,
            ActivityOptions {
                retry_policy: Some(RetryPolicy::new(3, Duration::from_secs(1))?),
                ..Default::default()
            },
        )?;
        retry.cancel()?;
        ctx.wait_for_event::<()>("finish")?.await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert!(matches!(
        response.actions[0].orchestrator_action_type,
        Some(Action::ScheduleTask(_))
    ));
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(&request(past, vec![failed(0, false)]), &f).unwrap();
    assert!(response.actions.is_empty());
}

#[test]
fn dropped_tasks_remain_scheduled() {
    let f = workflow(|ctx| async move {
        drop(ctx.create_timer(time(10))?);
        drop(ctx.call_activity(&activity(), 1)?);
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 2);
}

#[test]
fn replay_teardown_closes_context_before_user_destructors_run() {
    struct ScheduleOnDrop {
        context: OrchestrationContext,
        observed: Arc<Mutex<bool>>,
    }
    impl Drop for ScheduleOnDrop {
        fn drop(&mut self) {
            *self.observed.lock().unwrap() = self.context.call_activity(&activity(), 99).is_err();
        }
    }
    let observed = Arc::new(Mutex::new(false));
    let observation = observed.clone();
    let f = workflow(move |ctx| {
        let observed = observation.clone();
        async move {
            let _guard = ScheduleOnDrop {
                context: ctx.clone(),
                observed,
            };
            ctx.wait_for_event::<()>("hold")?.await?;
            Ok(Completion::Complete(None))
        }
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert!(response.actions.is_empty());
    assert!(*observed.lock().unwrap());
}

#[test]
fn continue_as_new_carries_fifo_buffer_and_trailing_events_not_delivered_waiters() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity(), 1)?.await?;
        // This waiter must not consume an event arriving after the root exits.
        let _waiter = ctx.wait_for_event::<i32>("trailing")?;
        ctx.continue_as_new(
            vec![2, 3],
            ContinueOptions {
                keep_unprocessed_events: true,
                new_version: Some("v2".into()),
            },
        )
    });
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(
        &request(
            past,
            vec![
                raised("z", "1"),
                raised("a", "2"),
                completed(0, "0"),
                raised("trailing", "3"),
                raised("z", "4"),
            ],
        ),
        &f,
    )
    .unwrap();
    let complete = terminal(&response);
    assert_eq!(complete.orchestration_status, 2);
    assert_eq!(complete.result.as_deref(), Some("[2,3]"));
    assert_eq!(complete.new_version.as_deref(), Some("v2"));
    let values: Vec<_> = complete
        .carryover_events
        .iter()
        .map(|event| match &event.event_type {
            Some(Event::EventRaised(event)) => event.input.as_deref().unwrap(),
            _ => panic!("non-external carryover"),
        })
        .collect();
    assert_eq!(values, ["1", "2", "3", "4"]);
}

#[test]
fn continue_as_new_does_not_carry_delivered_but_unawaited_event() {
    let f = workflow(|ctx| async move {
        let _received = ctx.wait_for_event::<i32>("item")?;
        ctx.wait_for_event::<()>("finish")?.await?;
        ctx.continue_as_new(
            (),
            ContinueOptions {
                keep_unprocessed_events: true,
                ..Default::default()
            },
        )
    });
    let response = replay(
        &request(
            start(),
            vec![
                raised("item", "1"),
                raised("finish", "null"),
                raised("item", "2"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).carryover_events.len(), 1);
}

#[test]
fn continue_as_new_default_discards_unprocessed_events() {
    let f = workflow(|ctx| async move { ctx.continue_as_new(1, ContinueOptions::default()) });
    let response = replay(&request(start(), vec![raised("item", "1")]), &f).unwrap();
    assert!(terminal(&response).carryover_events.is_empty());
}

#[test]
fn suspend_buffers_completions_and_resume_replays_in_order() {
    let f = workflow(|ctx| async move {
        let value = ctx.call_activity(&activity(), 1)?.await?;
        ctx.call_activity(&activity(), value)?.await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let suspended = vec![
        event(-1, Event::ExecutionSuspended(Default::default())),
        completed(0, "2"),
        event(-1, Event::ExecutionSuspended(Default::default())),
    ];
    let response = replay(&request(past.clone(), suspended.clone()), &f).unwrap();
    assert!(response.actions.is_empty());
    past.extend(suspended);
    let response = replay(
        &request(
            past.clone(),
            vec![event(-1, Event::ExecutionResumed(Default::default()))],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 1);
    past.extend([
        event(-1, Event::ExecutionResumed(Default::default())),
        schedule(1, "work", "2"),
    ]);
    let response = replay(&request(past, vec![completed(1, "3")]), &f).unwrap();
    assert_eq!(terminal(&response).orchestration_status, 1);
}

#[test]
fn resume_preserves_clock_and_replay_flags_for_buffered_events() {
    let f = workflow(|ctx| async move {
        ctx.wait_for_event::<()>("go")?.await?;
        assert_eq!(ctx.current_time(), time(5));
        assert!(ctx.is_replaying());
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.extend([
        event(-1, Event::ExecutionSuspended(Default::default())),
        turn(5),
        raised("go", "null"),
    ]);
    let response = replay(
        &request(
            past,
            vec![event(-1, Event::ExecutionResumed(Default::default()))],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(terminal(&response).orchestration_status, 1);
}

#[test]
fn termination_overrides_suspension_and_same_turn_normal_completion() {
    let f = workflow(|ctx| async move {
        ctx.wait_for_event::<()>("done")?.await?;
        Ok(Completion::Complete(Some("1".into())))
    });
    for events in [
        vec![
            event(-1, Event::ExecutionSuspended(Default::default())),
            raised("done", "null"),
        ],
        vec![raised("done", "null")],
    ] {
        let mut events = events;
        events.push(event(
            -1,
            Event::ExecutionTerminated(proto::ExecutionTerminatedEvent {
                input: Some("\"stop\"".into()),
                recurse: true,
            }),
        ));
        let response = replay(&request(start(), events), &f).unwrap();
        assert_eq!(response.actions.len(), 1);
        assert_eq!(terminal(&response).orchestration_status, 5);
        assert_eq!(terminal(&response).result.as_deref(), Some("\"stop\""));
    }
}

#[test]
fn child_orchestration_has_stable_id_and_replays_result() {
    let f = workflow(|ctx| async move {
        let child = OrchestrationRef::<i32, i32>::new("child")?.with_version("v2")?;
        let output = ctx
            .call_sub_orchestration(&child, 3, ChildOptions::default())?
            .await?;
        Ok(Completion::Complete(Some(output.to_string())))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    let Some(Action::CreateSubOrchestration(created)) =
        &response.actions[0].orchestrator_action_type
    else {
        panic!("expected child action");
    };
    assert_eq!(created.instance_id, "instance:0000");
    let mut past = start();
    past.push(event(
        0,
        Event::SubOrchestrationInstanceCreated(proto::SubOrchestrationInstanceCreatedEvent {
            name: created.name.clone(),
            version: created.version.clone(),
            instance_id: created.instance_id.clone(),
            input: created.input.clone(),
            ..Default::default()
        }),
    ));
    let response = replay(
        &request(
            past,
            vec![event(
                -1,
                Event::SubOrchestrationInstanceCompleted(
                    proto::SubOrchestrationInstanceCompletedEvent {
                        task_scheduled_id: 0,
                        result: Some("6".into()),
                    },
                ),
            )],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).result.as_deref(), Some("6"));
}

#[test]
fn child_failure_preserves_structured_details() {
    let f = workflow(|ctx| async move {
        ctx.call_sub_orchestration(
            &OrchestrationRef::<(), ()>::new("child")?,
            (),
            ChildOptions::default(),
        )?
        .await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.push(event(
        0,
        Event::SubOrchestrationInstanceCreated(proto::SubOrchestrationInstanceCreatedEvent {
            name: "child".into(),
            instance_id: "instance:0000".into(),
            input: Some("null".into()),
            ..Default::default()
        }),
    ));
    let mut failure = TaskFailure::new("Outer", "child error");
    failure.inner = Some(Box::new(TaskFailure::new("Inner", "root cause")));
    let response = replay(
        &request(
            past,
            vec![event(
                -1,
                Event::SubOrchestrationInstanceFailed(proto::SubOrchestrationInstanceFailedEvent {
                    task_scheduled_id: 0,
                    failure_details: Some(failure.clone().into_proto()),
                }),
            )],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(
        terminal(&response).failure_details,
        Some(failure.into_proto())
    );
}

#[test]
fn unknown_and_unsupported_history_never_silently_succeed() {
    let f = workflow(|ctx| async move {
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let error = replay(&request(start(), vec![proto::HistoryEvent::default()]), &f).unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
    for event_type in [
        Event::HistoryState(Default::default()),
        Event::ContinueAsNew(Default::default()),
        Event::ExecutionRewound(Default::default()),
    ] {
        let error = replay(&request(start(), vec![event(-1, event_type)]), &f).unwrap_err();
        assert!(matches!(error, Error::Unsupported(_)));
    }
}

#[test]
fn malformed_payload_becomes_structured_application_failure() {
    let f = workflow(|ctx| async move {
        ctx.call_activity(&activity(), 1)?.await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.push(schedule(0, "work", "1"));
    let response = replay(&request(past, vec![completed(0, "\"not an integer\"")]), &f).unwrap();
    assert_eq!(terminal(&response).orchestration_status, 3);
    assert!(
        terminal(&response)
            .failure_details
            .as_ref()
            .unwrap()
            .is_non_retriable
    );
}

fn entity_history(action: &proto::OrchestratorAction) -> proto::HistoryEvent {
    let Some(Action::SendEntityMessage(message)) = &action.orchestrator_action_type else {
        panic!("expected entity action");
    };
    event(
        action.id,
        match message.entity_message_type.as_ref().unwrap() {
            EntityMessage::EntityOperationCalled(called) => {
                let mut called = called.clone();
                called.parent_instance_id = None;
                called.parent_execution_id = None;
                Event::EntityOperationCalled(called)
            }
            EntityMessage::EntityOperationSignaled(signaled) => {
                Event::EntityOperationSignaled(signaled.clone())
            }
            EntityMessage::EntityLockRequested(requested) => {
                let mut requested = requested.clone();
                requested.parent_instance_id = None;
                Event::EntityLockRequested(requested)
            }
            EntityMessage::EntityUnlockSent(unlocked) => {
                let mut unlocked = unlocked.clone();
                unlocked.parent_instance_id = None;
                Event::EntityUnlockSent(unlocked)
            }
        },
    )
}

#[test]
fn entity_signal_call_and_response_replay_without_rescheduling() {
    let f = workflow(|ctx| async move {
        let entity = EntityId::new("Counter", "one")?;
        ctx.signal_entity(&entity, "add", 3)?;
        let result: i32 = ctx.call_entity(&entity, "get", ())?.await?;
        Ok(Completion::Complete(Some(result.to_string())))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(initial.actions.len(), 2);
    let mut past = start();
    past.extend(initial.actions.iter().map(entity_history));
    let Some(Event::EntityOperationCalled(called)) = &past[3].event_type else {
        panic!("expected entity call");
    };
    let reply = event(
        -1,
        Event::EntityOperationCompleted(proto::EntityOperationCompletedEvent {
            request_id: called.request_id.clone(),
            output: Some("3".into()),
        }),
    );
    let response = replay(&request(past, vec![reply]), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(terminal(&response).result.as_deref(), Some("3"));
}

#[test]
fn entity_lock_order_matches_dotnet_ordinal_utf16() {
    let factory = workflow(|context| async move {
        let bmp = EntityId::new("ordered", "\u{e000}")?;
        let supplementary = EntityId::new("ordered", "\u{10000}")?;
        let _lock = context
            .lock_entities(&[bmp.clone(), supplementary, bmp])?
            .await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &factory).unwrap();
    let Some(Action::SendEntityMessage(message)) = &response.actions[0].orchestrator_action_type
    else {
        panic!("expected entity lock message");
    };
    let Some(EntityMessage::EntityLockRequested(lock)) = &message.entity_message_type else {
        panic!("expected entity lock request");
    };
    assert_eq!(lock.lock_set, ["@ordered@\u{10000}", "@ordered@\u{e000}"]);
}

#[test]
fn entity_lock_hooks_are_ordered_and_release_only_on_logical_exit() {
    let f = workflow(|ctx| async move {
        let a = EntityId::new("Counter", "a")?;
        let b = EntityId::new("Counter", "b")?;
        let guard = ctx.lock_entities(&[b, a.clone(), a])?.await?;
        ctx.wait_for_event::<()>("release")?.await?;
        guard.release()?;
        Ok(Completion::Complete(None))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(initial.actions.len(), 1);
    let marker = entity_history(&initial.actions[0]);
    let Some(Event::EntityLockRequested(requested)) = &marker.event_type else {
        panic!("expected lock request");
    };
    assert_eq!(requested.lock_set, ["@counter@a", "@counter@b"]);
    let grant = event(
        -1,
        Event::EntityLockGranted(proto::EntityLockGrantedEvent {
            critical_section_id: requested.critical_section_id.clone(),
        }),
    );
    let mut past = start();
    past.push(marker);
    let waiting = replay(&request(past.clone(), vec![grant.clone()]), &f).unwrap();
    assert!(waiting.actions.is_empty(), "unloading must not unlock");
    past.push(grant);
    let released = replay(&request(past, vec![raised("release", "null")]), &f).unwrap();
    assert_eq!(released.actions.len(), 3);
    assert_eq!(released.actions[0].id, 1);
    assert_eq!(released.actions[1].id, 2);
    assert!(matches!(
        &entity_history(&released.actions[0]).event_type,
        Some(Event::EntityUnlockSent(unlocked)) if unlocked.target_instance_id.as_deref() == Some("@counter@a")
    ));
}

#[test]
fn entity_lock_restrictions_reject_nesting_children_and_continue_as_new() {
    let f = workflow(|ctx| async move {
        let entity = EntityId::new("Counter", "a")?;
        let lock = ctx.lock_entities(std::slice::from_ref(&entity))?;
        assert!(ctx.lock_entities(&[entity]).is_err());
        assert!(
            ctx.call_sub_orchestration(
                &OrchestrationRef::<(), ()>::new("child")?,
                (),
                ChildOptions::default()
            )
            .is_err()
        );
        assert!(
            ctx.continue_as_new::<_, ()>((), ContinueOptions::default())
                .is_err()
        );
        let _guard = lock.await?;
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
}

#[test]
fn race_event_timer_cancels_loser_and_replays_a_late_timer_marker() {
    let f = workflow(|ctx| async move {
        let event = ctx.wait_for_event::<i32>("response")?;
        let timer = ctx.create_timer(time(10))?;
        match ctx.race(event, timer).await? {
            RaceResult::Left { result, right } => {
                right.cancel()?;
                ctx.set_custom_status(result?)?;
            }
            RaceResult::Right { left, result } => {
                result?;
                left.cancel()?;
                ctx.set_custom_status("timeout")?;
            }
        }
        ctx.wait_for_event::<()>("finish")?.await?;
        Ok(Completion::Complete(None))
    });
    let mut past = start();
    past.extend([raised("response", "7"), timer_created(0, 10)]);
    let response = replay(
        &request(
            past,
            vec![turn(10), timer_fired(0, 10), raised("finish", "null")],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(response.custom_status.as_deref(), Some("7"));
    assert_eq!(response.actions.len(), 1);

    let mut past = start();
    past.push(timer_created(0, 10));
    let response = replay(
        &request(
            past,
            vec![
                turn(10),
                timer_fired(0, 10),
                raised("response", "8"),
                raised("finish", "null"),
            ],
        ),
        &f,
    )
    .unwrap();
    assert_eq!(response.custom_status.as_deref(), Some("\"timeout\""));
    assert_eq!(response.actions.len(), 1);
}

#[test]
fn suspended_unsupported_history_is_rejected_without_waiting_for_resume() {
    let f = workflow(|ctx| async move {
        ctx.wait_for_event::<()>("hold")?.await?;
        Ok(Completion::Complete(None))
    });
    let error = replay(
        &request(
            start(),
            vec![
                event(-1, Event::ExecutionSuspended(Default::default())),
                event(-1, Event::ExecutionRewound(Default::default())),
            ],
        ),
        &f,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Unsupported(_)));
}

#[test]
fn identical_timer_completion_does_not_advance_a_retry_twice() {
    let f = retry_workflow(true);
    let mut past = start();
    past.extend([
        schedule(0, "work", "1"),
        failed(0, false),
        timer_created(1, 5),
    ]);
    let response = replay(
        &request(past, vec![turn(5), timer_fired(1, 5), timer_fired(1, 5)]),
        &f,
    )
    .unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 2);
}

#[test]
fn invalid_retry_policy_is_rejected_before_any_command_is_allocated() {
    let f = workflow(|ctx| async move {
        let mut policy = RetryPolicy::new(2, Duration::from_secs(1))?;
        policy.backoff_coefficient = f64::NAN;
        assert!(
            ctx.call_activity_with_options(
                &activity(),
                9,
                ActivityOptions {
                    retry_policy: Some(policy),
                    ..Default::default()
                }
            )
            .is_err()
        );
        ctx.call_activity(&activity(), 1)?.await?;
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 0);
}

#[test]
fn entity_failure_and_changed_request_are_verified() {
    let f = workflow(|ctx| async move {
        let entity = EntityId::new("Counter", "one")?;
        let _: i32 = ctx.call_entity(&entity, "get", ())?.await?;
        Ok(Completion::Complete(None))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    let marker = entity_history(&initial.actions[0]);
    let Some(Event::EntityOperationCalled(called)) = &marker.event_type else {
        panic!("expected entity call");
    };
    let failure = TaskFailure::new("EntityError", "read failed");
    let reply = event(
        -1,
        Event::EntityOperationFailed(proto::EntityOperationFailedEvent {
            request_id: called.request_id.clone(),
            failure_details: Some(failure.clone().into_proto()),
        }),
    );
    let mut past = start();
    past.push(marker.clone());
    let response = replay(&request(past, vec![reply]), &f).unwrap();
    assert_eq!(
        terminal(&response).failure_details,
        Some(failure.into_proto())
    );

    let mut changed = marker;
    let Some(Event::EntityOperationCalled(called)) = &mut changed.event_type else {
        unreachable!();
    };
    called.operation = "delete".into();
    let error = replay(&request(start(), vec![changed]), &f).unwrap_err();
    assert!(matches!(error, Error::NonDeterminism(_)));
}

#[test]
fn held_entity_locks_enforce_membership_and_single_outstanding_call() {
    let f = workflow(|ctx| async move {
        let entity = EntityId::new("Counter", "one")?;
        let guard = ctx.lock_entities(std::slice::from_ref(&entity))?.await?;
        assert!(
            ctx.call_entity::<_, i32>(&EntityId::new("Counter", "other")?, "get", ())
                .is_err()
        );
        assert!(ctx.signal_entity(&entity, "add", 1).is_err());
        let call = ctx.call_entity::<_, i32>(&entity, "get", ())?;
        assert!(ctx.call_entity::<_, i32>(&entity, "get", ()).is_err());
        let result = call.await?;
        guard.release()?;
        Ok(Completion::Complete(Some(result.to_string())))
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    let marker = entity_history(&initial.actions[0]);
    let Some(Event::EntityLockRequested(requested)) = &marker.event_type else {
        panic!("expected lock request");
    };
    let grant = event(
        -1,
        Event::EntityLockGranted(proto::EntityLockGrantedEvent {
            critical_section_id: requested.critical_section_id.clone(),
        }),
    );
    let mut past = start();
    past.extend([marker, grant]);
    let calling = replay(&request(past.clone(), vec![]), &f).unwrap();
    assert_eq!(calling.actions.len(), 1);
    let call_marker = entity_history(&calling.actions[0]);
    let Some(Event::EntityOperationCalled(called)) = &call_marker.event_type else {
        panic!("expected entity call");
    };
    let reply = event(
        -1,
        Event::EntityOperationCompleted(proto::EntityOperationCompletedEvent {
            request_id: called.request_id.clone(),
            output: Some("11".into()),
        }),
    );
    past.push(call_marker);
    let finished = replay(&request(past, vec![reply]), &f).unwrap();
    assert_eq!(finished.actions.len(), 2);
    assert_eq!(terminal(&finished).result.as_deref(), Some("11"));
}

#[test]
fn empty_join_is_immediately_complete_without_allocating_an_action() {
    let f = workflow(|ctx| async move {
        assert!(ctx.join_all::<i32>(vec![]).await?.is_empty());
        Ok(Completion::Complete(None))
    });
    let response = replay(&request(vec![], start()), &f).unwrap();
    assert_eq!(response.actions.len(), 1);
    assert_eq!(response.actions[0].id, 0);
}

#[test]
fn replay_errors_also_close_context_before_user_teardown() {
    struct Guard(OrchestrationContext, Arc<Mutex<bool>>);
    impl Drop for Guard {
        fn drop(&mut self) {
            *self.1.lock().unwrap() = self.0.create_timer(time(5)).is_err();
        }
    }
    let closed = Arc::new(Mutex::new(false));
    let observed = closed.clone();
    let f = workflow(move |ctx| {
        let observed = observed.clone();
        async move {
            let _guard = Guard(ctx.clone(), observed);
            ctx.call_activity(&activity(), 1)?.await?;
            Ok(Completion::Complete(None))
        }
    });
    let error = replay(&request(start(), vec![schedule(0, "changed", "1")]), &f).unwrap_err();
    assert!(matches!(error, Error::NonDeterminism(_)));
    assert!(*closed.lock().unwrap());
}

#[test]
fn transport_errors_are_not_persisted_as_application_failures() {
    let f = workflow(|_| async move { Err(tonic::Status::unavailable("try again").into()) });
    let error = replay(&request(vec![], start()), &f).unwrap_err();
    assert!(matches!(error, Error::Rpc(_)));
}

#[test]
fn factory_receives_raw_input_and_can_construct_non_send_future() {
    let f: OrchestrationFactory = Arc::new(|ctx, input| {
        let local = Rc::new(input);
        async move {
            ctx.wait_for_event::<()>("go")?.await?;
            Ok(Completion::Complete((*local).clone()))
        }
        .boxed_local()
    });
    let response = replay(&request(start(), vec![raised("go", "null")]), &f).unwrap();
    assert_eq!(terminal(&response).result.as_deref(), Some("null"));
}

#[test]
fn normal_workflow_error_releases_granted_locks_without_drop_effects() {
    let f = workflow(|ctx| async move {
        let _guard = ctx
            .lock_entities(&[EntityId::new("Counter", "one")?])?
            .await?;
        Err(TaskFailure::new("ApplicationFailure", "scope failed").into())
    });
    let initial = replay(&request(vec![], start()), &f).unwrap();
    let marker = entity_history(&initial.actions[0]);
    let Some(Event::EntityLockRequested(requested)) = &marker.event_type else {
        panic!("expected lock request");
    };
    let grant = event(
        -1,
        Event::EntityLockGranted(proto::EntityLockGrantedEvent {
            critical_section_id: requested.critical_section_id.clone(),
        }),
    );
    let mut past = start();
    past.push(marker);
    let response = replay(&request(past, vec![grant]), &f).unwrap();
    assert_eq!(response.actions.len(), 2);
    assert!(matches!(
        entity_history(&response.actions[0]).event_type,
        Some(Event::EntityUnlockSent(_))
    ));
    assert_eq!(terminal(&response).orchestration_status, 3);
}
