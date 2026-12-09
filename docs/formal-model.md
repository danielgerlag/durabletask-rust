# Formal models and conformance

The bounded TLA+ models cover retry/cancellation and the worker completion
protocol. TLC checks their safety properties. A separate conformance check
executes TLC-generated retry histories through the real Rust replay engine and
compares its commands and logical outcomes with the model.
Neither model is a proof of the complete Rust implementation or scheduler.

## Run the checks

Install Java 17 or newer, Rust 1.88 or newer, `protoc`, Bash, and either
`sha256sum` or `shasum`, then run from the repository root:

```sh
bash scripts/check-tla.sh
```

The script verifies the vendored TLA+ tools JAR's pinned SHA-256 checksum and
runs exhaustive TLC checks with one worker and a 1 GiB heap. It then generates
fresh retry observations and runs the Rust conformance test. Model-checker output
stays under the ignored `target/tla` directory.
A failed invariant, conformance mismatch, or tool error exits
unsuccessfully. Docker is not required. The `model-check` CI job runs this same
command independently of emulator checks.

### Tool provenance

`tools/tla/tla2tools-1.8.0.jar` contains the official upstream build
`2026.12.06.053005` from commit
`ee917f66ce5cd75fe18845f5fdd9aa0dbdf41e9c`, originally downloaded from
`https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar`.
Its SHA-256 is
`28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b`.
Upstream replaces that release asset, so the exact bytes are checked into this
repository instead of being downloaded during checks. The upstream MIT license
is in `tools/tla/LICENSE`; bundled dependency notices remain inside the JAR.
Updating TLC requires replacing the JAR, recording its provenance here, updating
the runner's checksum, and rerunning all formal checks.

## Retry and cancellation

`specs/RetryCancellation.tla` explores command recording, successful and failed
attempts, backoff timer firings, identical duplicate completions, cancellation,
and replay after one worker restart.

| Configuration | Tasks | Maximum attempts per task |
|---|---:|---:|
| `RetryCancellation.cfg` | 2 | 2 |
| `RetryCancellationDepth.cfg` | 1 | 3 |

Both explore a restart at every reachable live-processing boundary, followed
by replay of every task's journal. Different tasks' replay steps may interleave.
Identical duplicate completions may occur arbitrarily often during live
processing; an invariant checks that each is a no-op on the entire task.
Duplicates are omitted from the canonical replay journal to keep it finite.
This reduction relies on the separately checked duplicate-idempotence property.

### Properties

- Each logical task resolves at most once.
- A retry needs its predecessor's retryable failure and a fired backoff timer.
- Attempts never exceed the configured maximum, which includes the first attempt.
- Cancellation prevents further attempts without recalling an already scheduled
  activity.
- Canceling a backoff suppresses an unrecorded timer, but a recorded timer may
  still fire without reviving the retry.
- Identical duplicate completions do not change commands, outcomes, or task state.
- Replaying the same journal reconstructs the complete saved local task state,
  including pending commands and suppression decisions.

The model also checks types and contiguous per-task command allocation. Its
command domain includes a spare backoff and attempt beyond the policy limit,
so the attempt-bound invariant can detect an overrun rather than assuming the
limit through the size of the domain.
Deadlock checking is disabled deliberately: quiescent or canceled tasks are
valid outcomes, and no progress or fairness property is claimed.

### Mapping to the runtime

| Model | Rust implementation |
|---|---|
| `InitialTask`, `Allocate` | `State::schedule`, `State::operation`, and `State::command` in `src/orchestration/state.rs` |
| `RecordCommand`, command statuses | `State::record` and `CommandStatus` |
| `Complete`, `Resolve` | `State::complete_action`, `retry_attempt`, `retry_timer`, and `complete_task_at` |
| `Cancel`, `Emitted` | `State::cancel` and the command filtering in `State::actions` |
| `Restart`, `ReplayEvent` | Fresh `State` construction and ordered event processing in `src/orchestration/replay.rs` |

An odd per-task slot is an activity attempt; an even slot is its backoff timer.
Slots abstract away the runtime's globally allocated action IDs. The model
therefore does not establish cross-task command-ID allocation correctness.
`StopFailure` represents either a non-retriable failure or a retry policy that
declines another attempt. Backoff calculations, clock arithmetic, and retry
timeouts themselves are not modeled.

A `Cancel` journal entry stands for a persisted input whose deterministic
workflow continuation calls `DurableTask::cancel`. It is not a new protocol
event or a claim that arbitrary application cancellation is automatically
persisted. Tasks are already scheduled in the initial state, and their user
code is abstracted away.

### Assumptions and limits

The scheduler preserves each task's event order, records a command before its
completion, and preserves accepted history across restarts. A command has one
consistent outcome; identical duplicate completions are allowed. Unknown
commands, conflicting completions, and duplicate schedule markers are invalid
protocol inputs, rather than modeled scheduler behaviors.

Command markers are accepted individually. Response batching, acknowledgment
loss, work-item redelivery, and scheduler storage are outside the retry model.
Cancellation cannot erase a recorded command or prevent an in-flight activity's
external effects. No exactly-once execution guarantee is assumed.

The retry model has no suspension, workflow termination, continue-as-new, event
buffering, entity locks, or worker shutdown. Replay uses the same abstract
transition operators as live processing, so its invariant checks reconstruction
and journaling consistency, not an independent refinement proof of replay.
One restart and the configured task/attempt bounds are finite search limits,
not proofs for arbitrary executions.

### Rust conformance

`RetryConformance.tla` extends the retry model with an observation exporter.
TLC, not another hand-written retry implementation, generates each canonical
reachable one-task journal with its emitted command slots and logical outcome.
`RetryConformance.cfg` uses one task and three maximum attempts.

The ignored test in `src/orchestration/tests/conformance.rs` reads the fresh TLC
log named by `DURABLETASK_RETRY_TRACES`. It translates the model inputs into real
protocol events and runs a workflow using `call_activity_with_options`, `race`,
and `DurableTask::cancel`. The workflow exposes the task outcome through custom
status and remains durably blocked so late completions can still be processed.

For each observation, the test compares command IDs/kinds, timer deadlines under
the adapter's fixed one-second retry policy, and logical task outcomes. It
repeats replay at every past/new-history split and injects old completions
individually and in reverse order after subsequent commands or cancellation.
Coverage assertions require every logical outcome, the final allowed attempt,
cancellation before timer recording, a late firing after timer cancellation,
and delayed duplicate completion cases.

The adapter normalizes a single chain's command slots to action IDs. It does
not check cross-task global ID allocation, arbitrary user workflows, or retry
clock arithmetic outside its fixed policy. Model `StopFailure` is represented
by a non-retriable task failure, not every possible timeout-policy decision.
The observation test is ignored in ordinary Rust runs so they do not need Java;
the formal-check script explicitly runs it and fails on missing or malformed
observations. Generated logs are not checked in or used as static golden files.

## Worker completion protocol

`specs/WorkerCompletion.tla` models one logical work item across delivery tokens
and worker connection generations. Different deliveries may produce different
results, but every retry of one delivery must resend the same result and token.

| Configuration | Delivery tokens | Completion attempts per delivery | Connection generations |
|---|---:|---:|---:|
| `WorkerCompletion.cfg` | 2 | 2 | 2 |
| `WorkerCompletionRetries.cfg` | 1 | 5 | 1 |

Five attempts matches the current `complete` loop. The smaller two-attempt
configuration explores redelivery and reconnect interleavings. An overflow
request slot permits the attempt-bound invariant to catch excessive retries.

The model distinguishes handler execution, result buffering, RPC submission,
server acceptance, client observation, retry delay, abandonment, and aborted
jobs. In-flight RPCs may reach the server after a client timeout or drain
timeout. A lost acknowledgment can therefore cause a retry after the result
was already committed. Expired or abandoned tokens cannot commit, and a
`NotFound` reply finishes the local job without asserting that the logical work
was committed: uncommitted work still belongs to the scheduler.

Disconnection stops intake and initiates a drain before reconnecting. Shutdown
also stops intake, but never reconnects, including when requested during an
existing disconnect drain or between generations. Handlers can return a result during
drain, cancel cooperatively and abandon their work, or remain unfinished until
the drain timeout aborts their jobs. A failed abandon leaves the token active
until scheduler expiration. Redelivery uses a new token and may execute the
handler again; no exactly-once external side-effect guarantee is claimed.

### Properties and implementation mapping

| Property | Runtime boundary in `src/worker.rs` |
|---|---|
| Completion retries keep the buffered response and token; one handler invocation per delivery | `process_work`, `execute_work`, and `complete` |
| Completion attempts respect the configured bound | The bounded `complete` loop; five attempts in the retry-depth configuration |
| Cooperative cancellation does not fabricate an application failure | `execute_work` and the canceled-work branch of `process_work` |
| No intake during drain; no reconnect after shutdown | `run_generation` and `run_until` |
| Abandoned or expired tokens cannot commit; one logical result is accepted | Scheduler assumptions around `complete` and `abandon`, not Rust-owned storage guarantees |

The scheduler is assumed to atomically validate tokens and persist an accepted
result at most once. The model checks its own use of those assumptions; it does
not establish the real service's implementation. Request loss, lease expiration,
timeouts, and acknowledgment loss are nondeterministic, with no fairness or
eventual-delivery assumption. Thus this is a safety model, not a proof of
eventual completion or recovery beyond the configured bounds.

This model abstracts transient transport errors as failed or timed-out RPCs.
It does not cover authentication, non-transient server errors, connection
initialization, the exact backoff durations, per-kind concurrency limits,
application I/O, or handlers that block synchronously inside a future's `poll`.
The real worker is still exercised by the existing transport emulator cases.

## Maintaining the checks

When changing the mapped runtime transitions, update the models as needed and
run the formal-check script. A conformance mismatch reports its model journal;
reduce it to a focused Rust regression case before changing runtime behavior.
Retain emulator checks for real scheduler behavior and keep scheduler guarantees
separate from SDK guarantees. Increasing model bounds does not replace checking
the model-to-code mapping or deliberately exercising invariant failure paths.
