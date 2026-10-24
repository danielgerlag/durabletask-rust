mod common;

use durabletask::{
    ActivityRef, CancellationToken, Completion, OrchestrationRef, Payload, Worker,
    client::{Client, StartOptions, Terminal, WaitOptions},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let connection = common::connection()?;
    let client = Client::connect(connection.clone()).await?;
    let increment = ActivityRef::<u32, u32>::new("example-increment")?;
    let sequence = OrchestrationRef::<u32, u32>::new("example-sequence")?;
    let mut worker = Worker::new(connection);
    worker.register_activity(&increment, |_, input| async move { Ok(input + 1) })?;
    worker.register_orchestration(&sequence, move |context, input| {
        let increment = increment.clone();
        async move {
            let first = context.call_activity(&increment, input)?.await?;
            let second = context.call_activity(&increment, first)?.await?;
            Ok(Completion::Complete(second))
        }
    })?;

    let shutdown = CancellationToken::new();
    let serving = worker.run_until(shutdown.clone());
    tokio::pin!(serving);
    let result = tokio::select! {
        result = &mut serving => {
            result?;
            return Err("worker stopped before the workflow completed".into());
        }
        result = async {
            let instance = client.start(&sequence, 40, StartOptions::default()).await?;
            client.wait(&instance, WaitOptions::default()).await
        } => result,
    };
    shutdown.cancel();
    serving.await?;
    match result? {
        Terminal::Completed {
            output: Payload::Present(value),
        } => println!("{value}"),
        outcome => return Err(format!("unexpected workflow outcome: {outcome:?}").into()),
    }
    Ok(())
}
