use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use durabletask::{
    ActivityRef, CancellationToken, Completion, Connection, OrchestrationRef, Payload, Worker,
    client::{Client, StartOptions, Terminal, WaitOptions},
};

#[path = "emulator/entities.rs"]
mod entities;
#[path = "emulator/transport.rs"]
mod transport;
#[path = "emulator/workflows.rs"]
mod workflows;

fn connection() -> Connection {
    static LOGGING: std::sync::Once = std::sync::Once::new();
    LOGGING.call_once(|| {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_test_writer()
            .init();
    });
    Connection::emulator(
        std::env::var("DTS_ENDPOINT").expect("run scripts/test-emulator.sh"),
        std::env::var("DTS_TASK_HUB").expect("run scripts/test-emulator.sh"),
    )
    .unwrap()
}

struct RunningWorker {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<durabletask::Result<()>>>,
}

impl RunningWorker {
    fn start(worker: Worker) -> Self {
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let task = tokio::spawn(async move { worker.run_until(cancellation).await });
        Self {
            stop,
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(40), self.task.take().unwrap())
            .await
            .expect("worker shutdown timed out")
            .unwrap()
            .unwrap();
    }
}

impl Drop for RunningWorker {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[tokio::test]
async fn scheduler_handshake() {
    connection().check().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn activity_sequence_persists_results_without_replaying_side_effects() {
    let client = Client::connect(connection()).await.unwrap();
    let activity = ActivityRef::<u32, u32>::new("sequence-increment").unwrap();
    let flow = OrchestrationRef::<u32, u32>::new("activity-sequence").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let activity_calls = calls.clone();
    let mut worker = Worker::new(connection());
    worker
        .register_activity(&activity, move |_, input| {
            let calls = activity_calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input + 1)
            }
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |ctx, input| {
            let activity = activity.clone();
            async move {
                let first = ctx.call_activity(&activity, input)?.await?;
                let second = ctx.call_activity(&activity, first)?.await?;
                Ok(Completion::Complete(second))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    let instance = client
        .start(&flow, 40, StartOptions::default())
        .await
        .unwrap();
    let outcome = tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker stopped before workflow completed: {result:?}"),
        outcome = tokio::time::timeout(Duration::from_secs(60), client.wait(&instance, WaitOptions::default())) =>
            outcome.expect("workflow did not finish").unwrap(),
    };
    match outcome {
        Terminal::Completed {
            output: Payload::Present(output),
        } => assert_eq!(output, 42),
        other => panic!("unexpected workflow outcome: {other:?}"),
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "completed activities must not rerun during replay"
    );
    running.stop().await;
}
