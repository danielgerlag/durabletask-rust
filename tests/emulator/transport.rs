use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use durabletask::{
    ActivityRef, CancellationToken, Completion, Connection, OrchestrationRef, Payload, Worker,
    client::{Client, EventOptions, GetOptions, StartOptions, Terminal, WaitOptions},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    task::{JoinHandle, JoinSet},
};

use super::{RunningWorker, connection};

#[derive(Default)]
struct LostAcknowledgement {
    marker: Vec<u8>,
    dropped: AtomicBool,
    attempts: AtomicUsize,
    observed: Notify,
}

struct Proxy {
    connection: Connection,
    stop: CancellationToken,
    disconnect: watch::Sender<u64>,
    task: Option<JoinHandle<io::Result<()>>>,
}

impl Proxy {
    async fn start(fault: Arc<LostAcknowledgement>) -> Self {
        let endpoint = std::env::var("DTS_ENDPOINT").unwrap();
        let upstream = endpoint.strip_prefix("http://").unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection = Connection::emulator(
            format!("http://{}", listener.local_addr().unwrap()),
            std::env::var("DTS_TASK_HUB").unwrap(),
        )
        .unwrap();
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let (disconnect, _) = watch::channel(0);
        let changes = disconnect.clone();
        let task = tokio::spawn(async move {
            let mut sockets = JoinSet::new();
            loop {
                tokio::select! {
                    () = cancellation.cancelled() => break,
                    result = sockets.join_next(), if !sockets.is_empty() => {
                        let result: Result<io::Result<()>, _> = result.unwrap();
                        match result.unwrap() {
                            Ok(()) => {}
                            Err(error) if matches!(error.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    socket = listener.accept() => {
                        let (client, _) = socket?;
                        let upstream = TcpStream::connect(&upstream).await?;
                        let fault = fault.clone();
                        let mut changed = changes.subscribe();
                        sockets.spawn(async move {
                            tokio::select! {
                                result = forward(client, upstream, fault) => result,
                                _ = changed.changed() => Ok(()),
                            }
                        });
                    }
                }
            }
            sockets.abort_all();
            while sockets.join_next().await.is_some() {}
            Ok(())
        });
        Self {
            connection,
            stop,
            disconnect,
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn forward(
    client: TcpStream,
    upstream: TcpStream,
    fault: Arc<LostAcknowledgement>,
) -> io::Result<()> {
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    let submitted = AtomicBool::new(false);
    let requests = async {
        let mut buffer = [0; 16 * 1024];
        let mut suffix = Vec::new();
        loop {
            let count = client_read.read(&mut buffer).await?;
            if count == 0 {
                return Ok(());
            }
            upstream_write.write_all(&buffer[..count]).await?;
            if !fault.marker.is_empty() && !submitted.load(Ordering::SeqCst) {
                suffix.extend_from_slice(&buffer[..count]);
                if suffix
                    .windows(fault.marker.len())
                    .any(|w| w == fault.marker)
                {
                    submitted.store(true, Ordering::SeqCst);
                    fault.attempts.fetch_add(1, Ordering::SeqCst);
                }
                let keep_from = suffix.len().saturating_sub(fault.marker.len() - 1);
                suffix.drain(..keep_from);
            }
        }
    };
    let responses = async {
        loop {
            let mut header = [0u8; 9];
            upstream_read.read_exact(&mut header).await?;
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
            let mut payload = vec![0u8; length];
            upstream_read.read_exact(&mut payload).await?;
            // An empty gRPC response DATA frame is emitted only after the RPC commits.
            if header[3] == 0
                && payload == [0, 0, 0, 0, 0]
                && submitted.load(Ordering::SeqCst)
                && !fault.dropped.swap(true, Ordering::SeqCst)
            {
                fault.observed.notify_one();
                return Ok(());
            }
            client_write.write_all(&header).await?;
            client_write.write_all(&payload).await?;
        }
    };
    tokio::select! {
        result = requests => result,
        result = responses => result,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_completion_acknowledgement_retries_the_result_not_the_activity() {
    let marker = format!("committed-{}", uuid::Uuid::new_v4());
    let fault = Arc::new(LostAcknowledgement {
        marker: marker.as_bytes().to_vec(),
        ..Default::default()
    });
    let proxy = Proxy::start(fault.clone()).await;
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), String>::new("lost-ack-flow").unwrap();
    let activity = ActivityRef::<(), String>::new("lost-ack-activity").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let invocations = calls.clone();
    let result = marker.clone();
    let mut worker = Worker::new(proxy.connection.clone());
    worker
        .register_activity(&activity, move |_, ()| {
            invocations.fetch_add(1, Ordering::SeqCst);
            let result = result.clone();
            async move { Ok(result) }
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |context, ()| {
            let activity = activity.clone();
            async move {
                Ok(Completion::Complete(
                    context.call_activity(&activity, ())?.await?,
                ))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    let instance = client
        .start(&flow, (), StartOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), fault.observed.notified())
        .await
        .expect("proxy never observed and dropped a committed acknowledgement");
    let outcome = tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker exited: {result:?}"),
        result = client.wait(&instance, WaitOptions::default()) => match result {
            Ok(outcome) => outcome,
            Err(error) => {
                let state = client.get(instance.id(), GetOptions::default()).await;
                let history = client.history(instance.id(), Default::default()).await;
                panic!("wait failed: {error}; state={state:?}; history={history:?}");
            }
        },
    };
    assert_eq!(
        outcome,
        Terminal::Completed {
            output: Payload::Present(marker),
        }
    );
    running.stop().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(fault.attempts.load(Ordering::SeqCst) >= 2);
    proxy.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnected_worker_stream_reconnects_without_repeating_completed_activity() {
    let proxy = Proxy::start(Arc::default()).await;
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("reconnected-flow").unwrap();
    let activity = ActivityRef::<(), u32>::new("reconnected-activity").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let invocations = calls.clone();
    let mut worker = Worker::new(proxy.connection.clone());
    worker
        .register_activity(&activity, move |_, ()| {
            invocations.fetch_add(1, Ordering::SeqCst);
            async { Ok(11) }
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |context, ()| {
            let activity = activity.clone();
            async move {
                let result = context.call_activity(&activity, ())?.await?;
                context.set_custom_status("waiting")?;
                let event = context.wait_for_event::<u32>("finish")?.await?;
                Ok(Completion::Complete(result + event))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    let instance = client
        .start(&flow, (), StartOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let metadata = client
                .get(instance.id(), GetOptions::default())
                .await
                .unwrap()
                .unwrap();
            if metadata.custom_status == Payload::Present(serde_json::json!("waiting")) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("activity result was never durably checkpointed");
    proxy.disconnect.send_modify(|generation| *generation += 1);
    client
        .raise_event(instance.id(), "finish", 31, EventOptions::default())
        .await
        .unwrap();
    let outcome = tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker exited: {result:?}"),
        // The pinned emulator releases abruptly lost work after its three-minute lease.
        result = client.wait(&instance, WaitOptions { timeout: Duration::from_secs(240), ..Default::default() }) => match result {
            Ok(outcome) => outcome,
            Err(error) => {
                let state = client.get(instance.id(), GetOptions::default()).await;
                let history = client.history(instance.id(), Default::default()).await;
                panic!("wait failed: {error}; state={state:?}; history={history:?}");
            }
        },
    };
    assert_eq!(
        outcome,
        Terminal::Completed {
            output: Payload::Present(42)
        }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    running.stop().await;
    proxy.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_lifecycle_cooperative_shutdown_abandons_instead_of_failing_activity() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("cooperative-stop-flow").unwrap();
    let activity = ActivityRef::<(), u32>::new("cooperative-stop-activity").unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let cleaned = Arc::new(AtomicBool::new(false));
    let make_worker = || {
        let mut worker = Worker::new(connection())
            .with_options(durabletask::WorkerOptions {
                shutdown_timeout: Duration::from_secs(2),
                ..Default::default()
            })
            .unwrap();
        let attempts = attempts.clone();
        let started = started.clone();
        let cleaned = cleaned.clone();
        worker
            .register_activity(&activity, move |context, ()| {
                let attempts = attempts.clone();
                let started = started.clone();
                let cleaned = cleaned.clone();
                async move {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        started.notify_one();
                        context.cancellation.cancelled().await;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        cleaned.store(true, Ordering::SeqCst);
                        return Err(durabletask::Error::Canceled);
                    }
                    Ok(42)
                }
            })
            .unwrap();
        let activity = activity.clone();
        worker
            .register_orchestration(&flow, move |context, ()| {
                let activity = activity.clone();
                async move {
                    Ok(Completion::Complete(
                        context.call_activity(&activity, ())?.await?,
                    ))
                }
            })
            .unwrap();
        worker
    };
    let running = RunningWorker::start(make_worker());
    let instance = client
        .start(&flow, (), StartOptions::default())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), running.stop())
        .await
        .expect("worker did not give the activity its cooperative shutdown grace");
    assert!(cleaned.load(Ordering::SeqCst));
    let mut restarted = RunningWorker::start(make_worker());
    let outcome = tokio::select! {
        result = restarted.task.as_mut().unwrap() => panic!("worker exited: {result:?}"),
        result = client.wait(&instance, WaitOptions::default()) => result.unwrap(),
    };
    assert_eq!(
        outcome,
        Terminal::Completed {
            output: Payload::Present(42)
        }
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_lifecycle_idle_subscription_is_cancelable() {
    let flow = OrchestrationRef::<(), ()>::new("idle-unstarted-flow").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, |_, ()| async { Ok(Completion::Complete(())) })
        .unwrap();
    let running = RunningWorker::start(worker);
    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_secs(2), running.stop())
        .await
        .expect("shutdown cannot wait for an idle GetWorkItems response");
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_lifecycle_transient_activation_failure_is_not_persisted() {
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), u32>::new("activation-transport-error").unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let executions = attempts.clone();
    let mut worker = Worker::new(connection());
    worker
        .register_orchestration(&flow, move |_, ()| {
            let attempts = executions.clone();
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(tonic::Status::unavailable("injected activation failure").into());
                }
                Ok(Completion::Complete(42))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    let instance = client
        .start(&flow, (), StartOptions::default())
        .await
        .unwrap();
    let outcome = tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker exited: {result:?}"),
        result = client.wait(&instance, WaitOptions::default()) => result.unwrap(),
    };
    assert_eq!(
        outcome,
        Terminal::Completed {
            output: Payload::Present(42)
        }
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_trace_context_round_trips_and_activity_tags_persist_in_history() {
    let trace = durabletask::TraceContext {
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into(),
        trace_state: Some("vendor=opaque".into()),
    };
    let client = Client::connect(connection()).await.unwrap();
    let flow = OrchestrationRef::<(), String>::new("trace-parent-flow").unwrap();
    let activity = ActivityRef::<(), String>::new("trace-parent-activity").unwrap();
    let mut worker = Worker::new(connection());
    worker
        .register_activity(&activity, |context, ()| async move {
            let trace = context
                .trace_context
                .expect("activity lost its trace context");
            assert_eq!(trace.trace_state.as_deref(), Some("vendor=opaque"));
            Ok(trace.trace_parent)
        })
        .unwrap();
    worker
        .register_orchestration(&flow, move |context, ()| {
            let activity = activity.clone();
            async move {
                Ok(Completion::Complete(
                    context
                        .call_activity_with_options(
                            &activity,
                            (),
                            durabletask::orchestration::ActivityOptions {
                                tags: [("purpose".into(), "trace".into())].into(),
                                ..Default::default()
                            },
                        )?
                        .await?,
                ))
            }
        })
        .unwrap();
    let mut running = RunningWorker::start(worker);
    let instance = client
        .start(
            &flow,
            (),
            StartOptions {
                trace_context: Some(trace.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let outcome = tokio::select! {
        result = running.task.as_mut().unwrap() => panic!("worker exited: {result:?}"),
        result = client.wait(&instance, WaitOptions::default()) => result.unwrap(),
    };
    assert_eq!(
        outcome,
        Terminal::Completed {
            output: Payload::Present(trace.trace_parent.clone())
        },
        "history: {:?}",
        client
            .history(instance.id(), Default::default())
            .await
            .unwrap()
    );
    let history = client
        .history(instance.id(), Default::default())
        .await
        .unwrap();
    let scheduled = history
        .iter()
        .find_map(|event| match &event.kind {
            durabletask::client::HistoryEventKind::TaskScheduled(task) => Some(task),
            _ => None,
        })
        .expect("activity scheduling history");
    assert_eq!(
        scheduled.tags.get("purpose").map(String::as_str),
        Some("trace")
    );
    assert_eq!(scheduled.trace.as_ref(), Some(&trace));
    running.stop().await;
}
