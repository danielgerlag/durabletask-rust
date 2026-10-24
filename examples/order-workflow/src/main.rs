mod emulator;
mod workflow;

use std::{
    error::Error,
    io::{self, BufRead, Write},
    process::ExitCode,
    time::Duration,
};

use durabletask::{
    CancellationToken, InstanceId, Payload, Worker,
    client::{
        Client, EventOptions, GetOptions, RuntimeStatus, StartOptions, Terminal, WaitOptions,
    },
};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] || args == ["-h"] {
        println!(
            "Run an interactive Durable Task order workflow.\n\nUsage: cargo run -p order-workflow\n\nRequires Docker and protoc. Press Enter to advance, or q / Ctrl+C to quit."
        );
        return ExitCode::SUCCESS;
    }
    if !args.is_empty() {
        eprintln!("Unexpected arguments. Use --help for usage.");
        return ExitCode::FAILURE;
    }
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Example failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> AppResult<()> {
    let mut emulator = emulator::Emulator::new();
    let shutdown = CancellationToken::new();
    let result = {
        let demo = run_demo(&mut emulator, &shutdown);
        tokio::pin!(demo);
        tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                shutdown.cancel();
                println!("\nStopping. Waiting for any startup command and worker cleanup...");
                let result = demo.await;
                match signal {
                    Ok(()) => result,
                    Err(error) => Err(error.into()),
                }
            }
            result = &mut demo => result,
        }
    };
    let cleanup = emulator.cleanup().await;
    if let Err(error) = &cleanup {
        eprintln!("Cleanup failed: {error}");
    }
    result?;
    cleanup
}

async fn run_demo(
    emulator: &mut emulator::Emulator,
    shutdown: &CancellationToken,
) -> AppResult<()> {
    let Some(ready) = emulator.start(shutdown).await? else {
        return Ok(());
    };
    println!("\nDTS endpoint: {}", ready.endpoint);
    println!("DTS dashboard: {}", ready.dashboard);
    println!("Task hub: {}", emulator::TASK_HUB);
    println!("Open the dashboard beside this terminal and select the default task hub.");
    println!("This demo reports order status; it does not charge, ship, or deliver anything.\n");

    let client = Client::connect(ready.connection.clone()).await?;
    let mut worker = Worker::new(ready.connection);
    workflow::register(&mut worker)?;
    let mut input = input_lines()?;
    let serving = worker.run_until(shutdown.clone());
    tokio::pin!(serving);
    tokio::select! {
        result = &mut serving => {
            result?;
            if shutdown.is_cancelled() {
                Ok(())
            } else {
                Err("worker stopped before the walkthrough finished".into())
            }
        }
        result = walkthrough(&client, &mut input) => {
            shutdown.cancel();
            let drained = serving.await;
            if let Err(error) = &drained {
                eprintln!("Worker shutdown failed: {error}");
            }
            result?;
            drained?;
            Ok(())
        }
        _ = shutdown.cancelled() => {
            serving.await?;
            Ok(())
        }
    }
}

async fn walkthrough(
    client: &Client,
    input: &mut mpsc::Receiver<io::Result<String>>,
) -> AppResult<()> {
    let order = workflow::Order {
        id: "order-42".into(),
    };
    let reference = workflow::reference()?;
    println!("Order: {}", order.id);
    if !advance(input, "place the order and start its workflow").await? {
        return Ok(());
    }
    let instance = client
        .start(
            &reference,
            order.clone(),
            StartOptions {
                instance_id: Some(InstanceId::new(&order.id)?),
                ..Default::default()
            },
        )
        .await?;
    println!("Instance: {}", instance.id());
    wait_for_status(client, instance.id(), "placed").await?;
    for event in ["paid", "shipped", "delivered"] {
        if !advance(input, &format!("send the '{event}' event")).await? {
            return Ok(());
        }
        println!("Sending event '{event}' to {}...", instance.id());
        client
            .raise_event(instance.id(), event, (), EventOptions::default())
            .await?;
        wait_for_status(client, instance.id(), event).await?;
    }
    match client.wait(&instance, WaitOptions::default()).await? {
        Terminal::Completed {
            output: Payload::Present(output),
        } => {
            println!("\nWorkflow: COMPLETED\nResult: {output}");
        }
        outcome => return Err(format!("unexpected workflow outcome: {outcome:?}").into()),
    }
    println!("Inspect the completed workflow's History in the dashboard before exiting.");
    advance(input, "clean up and close the dashboard").await?;
    Ok(())
}

async fn wait_for_status(client: &Client, id: &InstanceId, status: &str) -> AppResult<()> {
    timeout(Duration::from_secs(30), async {
        loop {
            if let Some(metadata) = client.get(id, GetOptions::default()).await? {
                if metadata.runtime_status == RuntimeStatus::Failed {
                    return Err(format!("workflow failed: {:?}", metadata.failure).into());
                }
                if metadata.custom_status == Payload::Present(serde_json::json!(status)) {
                    println!("Status: {status}");
                    if !metadata.runtime_status.is_terminal() {
                        println!(
                            "Workflow: {}",
                            format!("{:?}", metadata.runtime_status).to_ascii_uppercase()
                        );
                    }
                    return Ok(());
                }
                if metadata.runtime_status.is_terminal() {
                    return Err(format!(
                        "workflow ended before status '{status}': {:?}",
                        metadata.runtime_status
                    )
                    .into());
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| format!("workflow did not reach status '{status}' within 30 seconds"))?
}

fn input_lines() -> AppResult<mpsc::Receiver<io::Result<String>>> {
    let (sender, receiver) = mpsc::channel(1);
    // A dedicated thread lets Ctrl+C exit without Tokio waiting on a blocked stdin read.
    std::thread::Builder::new()
        .name("walkthrough-input".into())
        .spawn(move || {
            for line in io::stdin().lock().lines() {
                let failed = line.is_err();
                if sender.blocking_send(line).is_err() || failed {
                    break;
                }
            }
        })?;
    Ok(receiver)
}

async fn advance(input: &mut mpsc::Receiver<io::Result<String>>, action: &str) -> AppResult<bool> {
    loop {
        println!("\nPress Enter to {action}, or q to quit.");
        io::stdout().flush()?;
        let Some(line) = input.recv().await else {
            println!("Input closed. Stopping.");
            return Ok(false);
        };
        match line?.trim() {
            "" => return Ok(true),
            "q" | "Q" => return Ok(false),
            _ => println!("Enter advances one step; q quits."),
        }
    }
}
