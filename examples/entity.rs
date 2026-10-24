mod common;

use durabletask::{
    CancellationToken, Completion, Entity, EntityContext, EntityId, OrchestrationRef, Payload,
    TaskFailure, Worker,
    client::{Client, StartOptions, Terminal, WaitOptions},
};
use serde_json::{Value, json};

struct Counter;

#[durabletask::async_trait]
impl Entity for Counter {
    type State = i64;

    async fn dispatch(&self, context: &mut EntityContext<i64>) -> durabletask::Result<Value> {
        match context.operation.as_str() {
            "add" => {
                let amount = context.input::<i64>()?;
                context.set_state(context.state().copied().unwrap_or(0) + amount);
                Ok(json!(context.state()))
            }
            "get" => Ok(json!(context.state())),
            operation => Err(TaskFailure::new("UnknownOperation", operation)
                .non_retriable()
                .into()),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let connection = common::connection()?;
    let client = Client::connect(connection.clone()).await?;
    let sequence = OrchestrationRef::<EntityId, i64>::new("example-entity-sequence")?;
    let mut worker = Worker::new(connection);
    worker.register_entity("example-counter", Counter)?;
    worker.register_orchestration(&sequence, |context, id| async move {
        context.call_entity::<_, i64>(&id, "add", 5)?.await?;
        context.call_entity::<_, i64>(&id, "add", 7)?.await?;
        let count = context.call_entity::<_, i64>(&id, "get", ())?.await?;
        Ok(Completion::Complete(count))
    })?;

    let id = EntityId::new("example-counter", uuid::Uuid::new_v4().to_string())?;
    let shutdown = CancellationToken::new();
    let serving = worker.run_until(shutdown.clone());
    tokio::pin!(serving);
    let result = tokio::select! {
        result = &mut serving => {
            result?;
            return Err("worker stopped before the workflow completed".into());
        }
        result = async {
            let instance = client.start(&sequence, id, StartOptions::default()).await?;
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
