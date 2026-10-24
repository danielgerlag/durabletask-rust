use std::{path::PathBuf, process::Stdio, time::Duration};

use durabletask::{CancellationToken, Connection};
use tokio::{
    process::Command,
    time::{Instant, timeout},
};

use crate::AppResult;

const IMAGE: &str = "mcr.microsoft.com/dts/dts-emulator@sha256:361323065a608d605f9d3ae56b854eb11f1c47fcc16845a37f948f03ca9c5fac";
pub const TASK_HUB: &str = "default";

pub struct Emulator {
    name: String,
    creation_attempted: bool,
}

pub struct Ready {
    pub connection: Connection,
    pub endpoint: String,
    pub dashboard: String,
}

impl Emulator {
    pub fn new() -> Self {
        Self {
            name: format!("durabletask-orders-{}", uuid::Uuid::new_v4()),
            creation_attempted: false,
        }
    }

    pub async fn start(&mut self, shutdown: &CancellationToken) -> AppResult<Option<Ready>> {
        println!("Checking Docker...");
        docker(&["info", "--format", "{{.ServerVersion}}"]).await?;
        if shutdown.is_cancelled() {
            return Ok(None);
        }
        println!("Starting the local scheduler. The first run may download the emulator.");
        println!("Container: {}", self.name);
        self.creation_attempted = true;
        docker(&[
            "run",
            "--detach",
            "--name",
            &self.name,
            "--publish",
            "127.0.0.1::8080",
            "--publish",
            "127.0.0.1::8082",
            "--env",
            &format!("DTS_TASK_HUB_NAMES={TASK_HUB}"),
            IMAGE,
        ])
        .await?;
        if shutdown.is_cancelled() {
            return Ok(None);
        }
        let endpoint = format!(
            "http://{}",
            docker(&["port", &self.name, "8080/tcp"]).await?.trim()
        );
        let dashboard = format!(
            "http://{}",
            docker(&["port", &self.name, "8082/tcp"]).await?.trim()
        );
        let connection = Connection::emulator(&endpoint, TASK_HUB)?;
        let deadline = Instant::now() + Duration::from_secs(90);
        println!("Waiting for the scheduler's gRPC service...");
        loop {
            let check = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(None),
                result = timeout(Duration::from_secs(3), connection.check()) => result,
            };
            let error = match check {
                Ok(Ok(())) => {
                    return Ok(Some(Ready {
                        connection,
                        endpoint,
                        dashboard,
                    }));
                }
                Ok(Err(error)) => error.to_string(),
                Err(error) => error.to_string(),
            };
            if Instant::now() >= deadline {
                return Err(format!("scheduler did not become ready: {error}").into());
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(None),
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    }

    pub async fn cleanup(&self) -> AppResult<()> {
        if !self.creation_attempted {
            return Ok(());
        }
        let containers = docker(&[
            "ps",
            "--all",
            "--quiet",
            "--filter",
            &format!("name=^/{}$", self.name),
        ])
        .await?;
        if containers.trim().is_empty() {
            return Ok(());
        }
        let diagnostics: PathBuf = std::env::temp_dir().join(format!("{}.log", self.name));
        let logs = async {
            let text = docker(&["logs", &self.name]).await?;
            tokio::fs::write(&diagnostics, text).await?;
            println!("Diagnostics: {}", diagnostics.display());
            AppResult::Ok(())
        }
        .await;
        let removal = docker(&["rm", "--force", &self.name]).await;
        if let Err(error) = logs {
            eprintln!("Could not retain emulator diagnostics: {error}");
            removal?;
            return Err(error);
        }
        removal?;
        println!("Cleaned up the local scheduler. The dashboard is now closed.");
        Ok(())
    }
}

async fn docker(args: &[&str]) -> AppResult<String> {
    let output = timeout(
        Duration::from_secs(120),
        Command::new("docker")
            .args(args)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| format!("docker {} timed out", args[0]))?
    .map_err(|error| {
        format!(
            "could not run docker {}: {error}. Start Docker and try again.",
            args[0]
        )
    })?;
    if !output.status.success() {
        return Err(format!(
            "docker {} failed: {}",
            args[0],
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    let mut text = String::from_utf8(output.stdout)?;
    if args[0] == "logs" {
        text.push_str(&String::from_utf8_lossy(&output.stderr));
    }
    Ok(text)
}
