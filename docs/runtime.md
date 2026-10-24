# Runtime and replay

## Why orchestrations replay

An orchestration is the workflow code that coordinates activities, timers, and
events. Durable Task Scheduler saves its history, including activity results
and timer events.

When more work arrives, the worker starts the orchestration function again from
the beginning. As it reaches steps already recorded in history, the SDK returns
their saved results instead of running the activities again. This is replay.
New steps become persistent when the scheduler accepts the worker's response.

The orchestration context and its futures belong to one replay and do not
implement `Send`. You write async functions without a procedural macro, but
you are still responsible for making the code safe to replay.

Given the same history, an orchestration must schedule the same work in the same
order. This is the determinism requirement. Do not use network or filesystem
I/O, the system clock, random number generators, Tokio timers, `tokio::spawn`,
or `tokio::select!` inside an orchestration. Put external work in activities.
Use `current_time`, `new_uuid`, `sleep`, `create_timer`, `join_all`, and `race`
on `OrchestrationContext` instead.

The worker reports an error if scheduled commands no longer match history or
the workflow blocks without waiting on a durable operation. These checks cannot
catch every form of nondeterminism. They also cannot interrupt synchronous code
that never returns from a future's `poll` method, such as an infinite loop.

## Scheduling and cancellation

Scheduling work assigns its command ID immediately, before you await the
`DurableTask`. Polling the task checks for a result. Dropping it does not cancel
the scheduled work.

`race` chooses whichever completion appears first in history, even if that
completion is a failure. It also returns the other task, which you can still
await. Use `DurableTask::cancel` to cancel an unused timer or event subscription.
An activity or child workflow already sent to the scheduler cannot be recalled.
Canceling its retry chain stops future attempts, not work already in progress.

External-event names are case-insensitive for ASCII letters. Events that arrive
before their wait are buffered in arrival order. If several waits use the same
name, the most recently registered wait receives the next event. Prefer one
wait per event name unless your application needs this behavior.

`continue_as_new` returns `Completion::ContinueAsNew`. Its options choose
whether to keep unprocessed events and change the workflow version.
It starts a new execution with new input instead of adding to the old history.

## Failures and retries

An activity returns `durabletask::Result<O>`. Report an application failure with
`Err(TaskFailure::new(error_type, message).into())`. Add `.non_retriable()` to the
`TaskFailure` when retrying cannot help. In activity handlers, unexpected SDK
errors and panics also become non-retriable task failures.

`RetryPolicy::max_attempts` includes the first attempt. Retry delays use durable
timers, so they survive worker restarts. Options control how the delay grows
between attempts, its maximum length, and the total retry timeout.

Client deadlines and canceled waits return `Error::Timeout` or `Error::Canceled`.
They stop the client from waiting, not the orchestration from running.
`Terminal::Failed`, `Terminal::Canceled`, and `Terminal::Terminated` describe
the workflow's saved outcome.

Activities have at-least-once delivery: the scheduler can deliver the same work
more than once. For example, a worker can finish an external operation but lose
the acknowledgement that its result was saved.

Design external operations so repeating them does not apply the same change
twice. This is idempotency. Use the activity's instance, execution, and task IDs
to identify repeated work. Replay reuses results already in history, but it
cannot guarantee that an external operation runs exactly once.

## Entity transactions

An entity holds state between calls. The scheduler runs one operation at a time
for each entity, while different entities can run concurrently. Entity handlers
may await external I/O because they are not replayed like orchestrations.

Each operation starts with a working copy of the last successful state, read
from its saved JSON. Signals and orchestration starts are held until the
operation succeeds. The SDK then serializes the new state and result and checks
the response size.

If an operation fails, its state changes and outgoing actions are discarded.
Earlier successful operations in the same batch are kept. The scheduler must
accept the batch response before those changes become persistent.
The state type does not need to implement `Clone`.

No state and a state containing JSON `null` are different. Deleting an entity's
state removes it. A successful client signal means the scheduler accepted the
request, not that the operation succeeded. A signal has no waiting caller to
receive an operation failure.

The SDK cannot undo external I/O when an operation fails, and that I/O may repeat
if the scheduler delivers the operation again. `EntityContext::request_id` stays
the same for that operation. Use it to prevent duplicate external changes.
Reusing a client signal request ID does not make the service discard duplicate
signals.

When an entity starts an orchestration, the default instance ID is a UUID
derived from the operation's request ID and the action's position within that
operation. The ID stays the same if the operation is delivered again, even in a
different batch, as long as it produces the same actions in the same order.

## Entity locks

`lock_entities` sorts entity IDs and removes duplicates. It compares UTF-16 code
units to use the same ordering as .NET. Lock ownership survives replay and
worker restarts.

Release locks with `EntityLock::release`. Finishing the orchestration, whether
successfully or with an error, also releases its locks. Dropping the Rust lock
value does not unlock anything. This also applies when replay discards its
temporary futures.

While holding entity locks, an orchestration cannot acquire another lock set,
start a child workflow, or call an entity outside that set. It must release the
locks before continue-as-new. Canceling a pending lock request is not supported.
Service-side cleanup handles orphaned locks, which are locks left behind by
orchestrations that have ended.

## Worker connections and shutdown

`Worker::run_until` reconnects after temporary connection failures. It uses one
connection to receive work and another to send results. If sending a result must
be retried, the worker resends the same response and completion token rather
than running the handler again.

Cancel the supplied `CancellationToken` to stop receiving new work. The worker
signals cancellation to activity and entity handlers and gives them up to
`shutdown_timeout` to finish. If a handler returns `Error::Canceled` after its
token is canceled, the worker returns that work to the scheduler for another
attempt. It does not save an application failure.

A handler that ignores cancellation may exceed `shutdown_timeout`. The worker
reports a timeout if it cannot finish shutting down in time.

## Logging and tracing

The SDK creates `tracing` spans that identify the worker, instance, task, or
entity involved. It does not install a tracing subscriber or log payloads by
default. Check `context.is_replaying()` before writing application log messages
that you do not want repeated during replay.

You can supply a `TraceContext` when starting a workflow. That context is passed
to the scheduler and dispatched activities. The SDK does not automatically
create OpenTelemetry spans or configure an exporter.
