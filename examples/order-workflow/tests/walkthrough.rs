use std::{path::PathBuf, process::Stdio, time::Duration};

use durabletask::{
    Connection, InstanceId, Payload,
    client::{Client, GetOptions, HistoryEventKind, RuntimeStatus},
};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::TcpStream,
    process::{Child, ChildStdout, Command},
    time::timeout,
};

struct App {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    transcript: String,
    container: Option<String>,
    endpoint: Option<String>,
    dashboard: Option<String>,
    diagnostics: Option<PathBuf>,
}

impl App {
    fn start() -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_order-workflow"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            lines,
            transcript: String::new(),
            container: None,
            endpoint: None,
            dashboard: None,
            diagnostics: None,
        }
    }

    fn record(&mut self, line: &str) {
        self.transcript.push_str(line);
        self.transcript.push('\n');
        if let Some(name) = line.strip_prefix("Container: ") {
            let suffix = name.strip_prefix("durabletask-orders-").unwrap();
            uuid::Uuid::parse_str(suffix).unwrap();
            self.container = Some(name.to_owned());
        }
        if let Some(endpoint) = line.strip_prefix("DTS endpoint: ") {
            self.endpoint = Some(endpoint.to_owned());
        }
        if let Some(dashboard) = line.strip_prefix("DTS dashboard: ") {
            self.dashboard = Some(dashboard.to_owned());
        }
        if let Some(path) = line.strip_prefix("Diagnostics: ") {
            self.diagnostics = Some(PathBuf::from(path));
        }
    }

    async fn until(&mut self, expected: &str) {
        timeout(Duration::from_secs(180), async {
            loop {
                let line =
                    self.lines.next_line().await.unwrap().unwrap_or_else(|| {
                        panic!("app exited before {expected}\n{}", self.transcript)
                    });
                self.record(&line);
                if line.contains(expected) {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("app never printed {expected}\n{}", self.transcript));
    }

    async fn send(&mut self, line: &str) {
        let input = self.child.stdin.as_mut().unwrap();
        input
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        input.flush().await.unwrap();
    }

    async fn client(&self) -> Client {
        Client::connect(Connection::emulator(self.endpoint.as_ref().unwrap(), "default").unwrap())
            .await
            .unwrap()
    }

    async fn finish(mut self) {
        timeout(Duration::from_secs(60), async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                self.record(&line);
            }
            let status = self.child.wait().await.unwrap();
            assert!(
                status.success(),
                "app failed: {status}\n{}",
                self.transcript
            );
        })
        .await
        .unwrap_or_else(|_| panic!("app did not exit\n{}", self.transcript));
        let name = self.container.as_ref().expect("app created a container");
        let remaining = Command::new("docker")
            .args([
                "ps",
                "--all",
                "--quiet",
                "--filter",
                &format!("name=^/{name}$"),
            ])
            .output()
            .await
            .unwrap();
        assert!(remaining.status.success());
        assert!(remaining.stdout.is_empty(), "app leaked container {name}");
        self.container = None;
        let diagnostics = self.diagnostics.take().expect("retained diagnostics path");
        let logs = tokio::fs::read_to_string(&diagnostics).await.unwrap();
        if self.endpoint.is_some() {
            assert!(!logs.is_empty());
        }
        tokio::fs::remove_file(diagnostics).await.unwrap();
    }
}

impl Drop for App {
    fn drop(&mut self) {
        if let Err(error) = self.child.start_kill() {
            eprintln!("Failed to stop test app: {error}");
        }
        if let Some(name) = &self.container {
            match std::process::Command::new("docker")
                .args(["rm", "--force", name])
                .output()
            {
                Ok(output) if output.status.success() => {}
                Ok(output) => {
                    eprintln!("Test cleanup: {}", String::from_utf8_lossy(&output.stderr))
                }
                Err(error) => eprintln!("Test cleanup failed: {error}"),
            }
        }
    }
}

#[tokio::test]
async fn enter_drives_durable_events_and_keeps_dashboard_until_exit() {
    let mut app = App::start();
    app.until("Press Enter to place").await;
    let client = app.client().await;
    let id = InstanceId::new("order-42").unwrap();
    assert!(
        client
            .get(&id, GetOptions::default())
            .await
            .unwrap()
            .is_none()
    );
    app.send("invalid").await;
    app.until("Enter advances one step; q quits.").await;
    app.until("Press Enter to place").await;
    app.send("").await;
    app.until("Status: placed").await;

    for status in ["paid", "shipped", "delivered"] {
        app.until(&format!("Press Enter to send the '{status}' event"))
            .await;
        let metadata = client
            .get(&id, GetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata.runtime_status, RuntimeStatus::Running);
        app.send("").await;
        app.until(&format!("Status: {status}")).await;
    }
    app.until("Press Enter to clean up and close the dashboard")
        .await;
    assert!(app.child.try_wait().unwrap().is_none());
    let metadata = client
        .get(&id, GetOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.runtime_status, RuntimeStatus::Completed);
    assert_eq!(
        metadata.output,
        Payload::Present(json!("Order order-42 delivered."))
    );
    assert_eq!(metadata.custom_status, Payload::Present(json!("delivered")));
    let history = client.history(&id, Default::default()).await.unwrap();
    let events: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.kind {
            HistoryEventKind::EventRaised { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(events, ["paid", "shipped", "delivered"]);
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::TaskCompleted { .. }))
            .count(),
        4
    );
    let address = app
        .dashboard
        .as_ref()
        .unwrap()
        .strip_prefix("http://")
        .unwrap();
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    timeout(
        Duration::from_secs(10),
        socket.read_to_string(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    app.send("").await;
    app.finish().await;
}

#[tokio::test]
async fn quit_and_closed_input_clean_up_without_finishing_the_workflow() {
    for close_input in [false, true] {
        let mut app = App::start();
        app.until("Press Enter to place").await;
        app.send("").await;
        app.until("Press Enter to send the 'paid' event").await;
        if close_input {
            drop(app.child.stdin.take());
        } else {
            app.send("q").await;
        }
        app.finish().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_c_cleans_up_during_startup_and_with_stdin_blocked() {
    for during_startup in [true, false] {
        let mut app = App::start();
        if during_startup {
            app.until("Container: ").await;
        } else {
            app.until("Press Enter to place").await;
        }
        let pid = app.child.id().unwrap().to_string();
        let status = Command::new("kill")
            .args(["-INT", &pid])
            .status()
            .await
            .unwrap();
        assert!(status.success());
        app.finish().await;
    }
}
