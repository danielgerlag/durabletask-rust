# Walk an order through a durable workflow

Start a Rust worker and watch an order move through placed, paid, shipped, and
delivered. Advance each step from the terminal while inspecting the saved
history in the scheduler dashboard.

## Run it

From the repository root:

```sh
cargo run --locked -p order-workflow
```

You can also run it by pointing Cargo at the app's `Cargo.toml`:

```sh
cargo run --locked --manifest-path examples/order-workflow/Cargo.toml
```

You need Rust 1.88 or newer, `protoc`, and Docker running. The first run
may download the Durable Task Scheduler emulator image. No Azure account,
.NET SDK, database, or environment variables are needed.

The app starts its own emulator on available localhost ports. Open the printed
**DTS dashboard** URL and select the **default** task hub.

1. Press Enter to place `order-42`. The app starts `OrderWorkflow` and waits until
   its first activity completes. Open the instance's **History** in the dashboard.
2. Press Enter to send the `paid` event. The workflow finishes waiting for payment,
   reports the new status, and waits for shipment.
3. Press Enter to send `shipped`, then Enter again to send `delivered`.
   Refresh the dashboard after each step to see the events and activities.
4. After completion, inspect the history. The app stays open until you press
   Enter or `q` again.

After each step, the app reads the saved status from the scheduler and prints it.
The final output includes:

```text
Workflow: COMPLETED
Result: Order order-42 delivered.
```

Press `q` or Ctrl+C to stop early. The app also stops if its input stream closes.
It stops the worker, saves emulator logs at the printed path, and removes only
its own container. Removing the container closes the dashboard and deletes the
demo's history.

If you press Ctrl+C during startup, the app waits for any Docker command already
running to finish or time out, then removes the container.

## Read the workflow

[`src/workflow.rs`](src/workflow.rs) contains the orchestration and reporting
activity. The workflow waits for `paid`, `shipped`, and `delivered`, in that order.
The activity prints a status message. It does not take payment or arrange
shipping. The scheduler can deliver an activity more than once, so the same
status message may print again.

[`src/main.rs`](src/main.rs) runs the interactive client and worker.
[`src/emulator.rs`](src/emulator.rs) starts the emulator, waits until it accepts
requests, and removes the container on exit.
All order-specific behavior stays in this example, outside the SDK.

## Run the app's tests

With Docker running:

```sh
cargo test --locked -p order-workflow --features emulator-tests --test walkthrough -- --test-threads=1
```

These tests run the app and send input to its terminal prompts. They check saved
events and activity results, open the dashboard, and confirm that the container
is removed on exit. They also cover `q`, closed input, and Ctrl+C on Unix systems.
