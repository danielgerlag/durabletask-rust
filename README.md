# Durable Task for Rust

A Rust client and worker for Azure Durable Task Scheduler and its local emulator.
Write workflows as Rust async functions. The scheduler records their progress
so they can resume after a worker restarts.

This is an independent SDK, not a Microsoft-supported Rust SDK. Tests against
the local emulator cover the nine features in Microsoft's
[SDK comparison](https://learn.microsoft.com/azure/durable-task/sdks/durable-task-overview#available-durable-task-sdks).
The SDK has not yet been tested against a live Azure deployment.

## Run a workflow locally

Use Rust 1.88 or newer, the Protocol Buffers compiler `protoc`, and Docker.
On macOS, install `protoc` with `brew install protobuf`. On Ubuntu, install
the `protobuf-compiler` package.

Start Docker, then run the walkthrough from the repository root:

```sh
cargo run --locked -p order-workflow
```

Press Enter to advance an order from placed to paid, shipped, and delivered.
The app starts its own emulator and prints a dashboard URL where you can inspect
the workflow history. Press `q` or Ctrl+C to quit and remove the demo's container.
See the [order workflow app](examples/order-workflow/README.md) for the full walkthrough.

## Run the minimal examples

These smaller examples connect to an emulator that you start yourself.

Start the emulator version used by the tests in one terminal:

```sh
docker run --rm --name durabletask-rust-demo \
  --publish 127.0.0.1:8080:8080 --publish 127.0.0.1:8082:8082 \
  --env DTS_TASK_HUB_NAMES=rust-demo \
  mcr.microsoft.com/dts/dts-emulator@sha256:361323065a608d605f9d3ae56b854eb11f1c47fcc16845a37f948f03ca9c5fac
```

After the emulator starts, run the examples in another terminal:

```sh
export DTS_ENDPOINT=http://127.0.0.1:8080
export DTS_TASK_HUB=rust-demo
cargo run --locked --example sequence
cargo run --locked --example entity
```

The sequence prints `42`. The entity example prints `12`.
Each example starts a worker, runs a workflow, prints its result, and stops the
worker. Their source is in `examples/sequence.rs` and `examples/entity.rs`.
The emulator dashboard is at `http://127.0.0.1:8082`.
Stop the emulator with Ctrl+C when you finish.

## Use the library

To use this checkout from another Rust project, add it to that project's
`Cargo.toml`. Adjust the path to match your directories:

```toml
[dependencies]
durabletask = { path = "../durabletask-rust" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Task references specify the task's name, optional version, and Rust input and
output types. This function registers an activity and a workflow, then submits
a workflow instance:

```rust,no_run
use durabletask::{
	ActivityRef, Completion, Connection, OrchestrationRef, Worker,
	client::{Client, StartOptions},
};

async fn example() -> durabletask::Result<()> {
	let connection = Connection::emulator("http://localhost:8080", "rust-demo")?;
	let activity = ActivityRef::<u32, u32>::new("increment")?;
	let workflow = OrchestrationRef::<u32, u32>::new("sequence")?;
	let mut worker = Worker::new(connection.clone());
	worker.register_activity(&activity, |_, input| async move { Ok(input + 1) })?;
	worker.register_orchestration(&workflow, move |context, input| {
		let activity = activity.clone();
		async move {
			let output = context.call_activity(&activity, input)?.await?;
			Ok(Completion::Complete(output))
		}
	})?;
	let client = Client::connect(connection).await?;
	let instance = client.start(&workflow, 41, StartOptions::default()).await?;
	Ok(())
}
```

To process the submitted workflow, run `Worker::run_until` in a separate async
task or process. The runnable examples show how to keep the worker running while
the client waits. Match the `Terminal` value returned by `Client::wait` to
distinguish a completed workflow from a failed, canceled, or terminated one.

## Documentation

- [Runtime and replay](docs/runtime.md) explains how workflows resume, why work can repeat, and how entity state is saved.
- [Formal models and conformance](docs/formal-model.md) describes the bounded TLA+ models, Rust replay conformance checks, and how to run them.
- [Compatibility and limits](docs/compatibility.md) lists supported features, management methods, and service restrictions.
- [Connect to Azure](docs/azure.md) describes credentials, TLS, and task-hub configuration.
- `cargo doc --all-features --open` generates the API reference.

## Run checks and tests

```sh
bash scripts/verify.sh
```

Docker must be running. The script checks formatting and runs Clippy with
warnings treated as errors. It also runs unit tests, documentation examples,
emulator tests, the interactive app's startup and cleanup tests, and the minimal
examples. Each emulator uses its own container and available localhost ports.
The script removes those containers on exit without stopping other containers.

The disconnect test takes about three minutes: it waits for the emulator to make
the disconnected worker's work available again. Compilation and the other tests
add to that time. To run only the entity tests, use
`bash scripts/test-emulator.sh entities`. A filter that matches no tests is an error.

The upstream protocol revision and license are in `proto/SOURCE` and
`proto/LICENSE`. The SDK uses the MIT license.
