use std::{collections::BTreeSet, fs};

use serde::Deserialize;

use super::*;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelCase {
    max_attempts: u32,
    history: Vec<ModelEvent>,
    emitted: BTreeSet<i32>,
    result: ModelResult,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelEvent {
    kind: ModelEventKind,
    slot: i32,
    value: ModelOutcome,
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum ModelEventKind {
    Record,
    Complete,
    Cancel,
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum ModelOutcome {
    None,
    Success,
    RetryableFailure,
    StopFailure,
    Fired,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
enum ModelResult {
    Pending,
    Succeeded,
    Failed,
    Canceled,
}

fn factory(max_attempts: u32) -> OrchestrationFactory {
    workflow(move |context| async move {
        let task = context.call_activity_with_options(
            &activity(),
            1,
            ActivityOptions {
                retry_policy: Some(RetryPolicy::new(max_attempts, Duration::from_secs(1))?),
                ..Default::default()
            },
        )?;
        let cancel = context.wait_for_event::<()>("cancel")?;
        let outcome = match context.race(task, cancel).await? {
            RaceResult::Left { result, .. } => result,
            RaceResult::Right { left, result } => {
                result?;
                left.cancel()?;
                left.await
            }
        };
        let status = match outcome {
            Ok(_) => "Succeeded",
            Err(Error::Canceled) => "Canceled",
            Err(Error::TaskFailed(_)) => "Failed",
            Err(error) => return Err(error),
        };
        context.set_custom_status(status)?;
        context.wait_for_event::<()>("finish")?.await?;
        Ok(Completion::Complete(None))
    })
}

fn materialize(case: &ModelCase) -> (Vec<proto::HistoryEvent>, Vec<proto::HistoryEvent>) {
    let mut history = start();
    let mut completions = Vec::new();
    for entry in &case.history {
        let id = entry.slot - 1;
        let marker = match (&entry.kind, &entry.value) {
            (ModelEventKind::Record, ModelOutcome::None) if entry.slot % 2 == 1 => {
                schedule(id, "work", "1")
            }
            (ModelEventKind::Record, ModelOutcome::None) => {
                timer_created(id, i64::from(entry.slot / 2))
            }
            (ModelEventKind::Complete, ModelOutcome::Success) => completed(id, "1"),
            (ModelEventKind::Complete, ModelOutcome::RetryableFailure) => failed(id, false),
            (ModelEventKind::Complete, ModelOutcome::StopFailure) => failed(id, true),
            (ModelEventKind::Complete, ModelOutcome::Fired) => {
                history.push(turn(i64::from(entry.slot / 2)));
                timer_fired(id, i64::from(entry.slot / 2))
            }
            (ModelEventKind::Cancel, ModelOutcome::None) => raised("cancel", "null"),
            _ => panic!("unsupported model event: {entry:?}"),
        };
        if matches!(entry.kind, ModelEventKind::Complete) {
            completions.push(marker.clone());
        }
        history.push(marker);
    }
    (history, completions)
}

fn check_response(
    case: &ModelCase,
    factory: &OrchestrationFactory,
    history: &[proto::HistoryEvent],
    split: usize,
) {
    let response = replay(
        &request(history[..split].to_vec(), history[split..].to_vec()),
        factory,
    )
    .unwrap_or_else(|error| panic!("model history failed at split {split}: {case:?}: {error}"));
    let emitted = response
        .actions
        .iter()
        .map(|command| {
            let slot = command.id + 1;
            match &command.orchestrator_action_type {
                Some(Action::ScheduleTask(action)) if slot % 2 == 1 => {
                    assert_eq!(action.name, "work", "{case:?}");
                    assert_eq!(action.input.as_deref(), Some("1"), "{case:?}");
                }
                Some(Action::CreateTimer(action)) if slot % 2 == 0 => {
                    assert_eq!(
                        action.fire_at,
                        Some(timestamp(time(i64::from(slot / 2)))),
                        "{case:?}"
                    );
                }
                action => panic!("unexpected command in model replay: {action:?}; {case:?}"),
            }
            slot
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        response.actions.len(),
        emitted.len(),
        "duplicate command IDs: {case:?}"
    );
    assert_eq!(emitted, case.emitted, "split {split}: {case:?}");
    let result = match response.custom_status {
        Some(status) => serde_json::from_str::<ModelResult>(&status).unwrap(),
        None => ModelResult::Pending,
    };
    assert_eq!(result, case.result, "split {split}: {case:?}");
}

#[test]
#[ignore = "requires fresh TLC observations; run bash scripts/check-tla.sh"]
fn retry_model_traces_conform_to_rust_replay() {
    let path = std::env::var("DURABLETASK_RETRY_TRACES")
        .expect("DURABLETASK_RETRY_TRACES must name the freshly generated TLC log");
    let observations = fs::read_to_string(path).expect("cannot read TLC observations");
    let mut seen = BTreeSet::new();
    let mut results = BTreeSet::new();
    let mut deepest_attempt = false;
    let mut canceled_unrecorded_backoff = false;
    let mut canceled_backoff_fired_late = false;
    let mut duplicate_cases = 0;
    for line in observations.lines() {
        if !line.starts_with("\"RETRY_CONFORMANCE ") {
            continue;
        }
        let message: String = serde_json::from_str(line).expect("malformed TLC observation string");
        let payload = message.strip_prefix("RETRY_CONFORMANCE ").unwrap();
        if !seen.insert(payload.to_owned()) {
            continue;
        }
        let case: ModelCase = serde_json::from_str(payload).expect("malformed model observation");
        results.insert(case.result);
        let last_attempt = 2 * i32::try_from(case.max_attempts).unwrap() - 1;
        deepest_attempt |= case.emitted.contains(&last_attempt);
        if let Some(cancel) = case
            .history
            .iter()
            .position(|entry| matches!(entry.kind, ModelEventKind::Cancel))
        {
            canceled_unrecorded_backoff |= cancel > 0
                && matches!(
                    case.history[cancel - 1],
                    ModelEvent {
                        kind: ModelEventKind::Complete,
                        value: ModelOutcome::RetryableFailure,
                        ..
                    }
                );
            canceled_backoff_fired_late |= case.history[cancel + 1..]
                .iter()
                .any(|entry| matches!(entry.value, ModelOutcome::Fired));
        }
        let factory = factory(case.max_attempts);
        let (history, completions) = materialize(&case);
        for split in 0..=history.len() {
            check_response(&case, &factory, &history, split);
        }
        // Also deliver old completions after later commands and cancellation.
        // These are omitted from the model's canonical journal.
        for completion in &completions {
            let mut duplicated = history.clone();
            duplicated.push(completion.clone());
            check_response(&case, &factory, &duplicated, history.len());
            duplicate_cases += 1;
        }
        if !completions.is_empty() {
            let mut duplicated = history.clone();
            duplicated.extend(completions.into_iter().rev());
            check_response(&case, &factory, &duplicated, 0);
        }
    }
    assert_eq!(
        results,
        BTreeSet::from([
            ModelResult::Pending,
            ModelResult::Succeeded,
            ModelResult::Failed,
            ModelResult::Canceled,
        ]),
        "TLC must export every logical outcome"
    );
    assert!(
        deepest_attempt,
        "TLC never reached the final allowed attempt"
    );
    assert!(
        canceled_unrecorded_backoff,
        "TLC never canceled an unrecorded backoff timer"
    );
    assert!(
        canceled_backoff_fired_late,
        "TLC never fired a recorded backoff timer after cancellation"
    );
    assert!(
        duplicate_cases > 0,
        "no duplicate completions were exercised"
    );
    println!(
        "Checked {} TLC observations and {duplicate_cases} delayed duplicate completions",
        seen.len()
    );
}
