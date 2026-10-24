# Compatibility and limits

## Supported features

The default build includes both client and worker. The optional `azure` feature
adds Azure Identity integration. `emulator-tests` enables the integration test
target and is not required by applications.

| Feature | Support |
| --- | --- |
| Orchestrations | Rust async workflows that replay from saved history, JSON input and output, custom status, replay-safe time and UUIDs |
| Activities | Async handlers, structured errors, caught panics, at-least-once delivery |
| Sub-orchestrations | Typed references, explicit versions and instance IDs, durable retries |
| Durable timers | Wait until a deadline or for a duration, including across worker restarts |
| External events | Wait for named events, buffer early events, cancel waits |
| Retry policies | Limit attempts, increase delays between attempts, set timeouts, skip retries for marked failures |
| Continue-as-new | Start a new execution with new input and version, optionally keeping unprocessed events |
| Suspend and resume | Pause and resume workflows without losing buffered events |
| Durable entities | Async operations, saved state, calls, signals, scheduled starts, outgoing actions, locks |
| Task composition | Start tasks in parallel, wait for all results, or select the first completion recorded in history |
| Management | Start, get, wait, wait-for-start, events, terminate, suspend, resume, restart, query, list, purge, history |
| Entity management | Signal, read state, query one page at a time, remove empty entities and orphaned locks |

`Client::restart` preserves the original input and can reuse the instance ID or
create a new one. Both options are tested against the emulator. It calls the
service's restart operation rather than combining terminate and start requests.

Rewind is not supported. The worker rejects `ExecutionRewound` history, along
with legacy `HistoryState` and `ContinueAsNew` events. The current
continue-as-new API is supported. Recurring schedules and automatic storage of
large payloads in blob storage are not supported.

## Data and versioning

Inputs, outputs, and state use Serde JSON. When reading a JSON payload:

- `Payload::NotRequested` means the request excluded that data.
- `Payload::Absent` means there was no value.
- `Payload::Present(Value::Null)` means the value was JSON `null`.

The scheduler identifies tasks by their registered names and versions, not Rust
type names. If you change a data format, keep it compatible with existing
instances or introduce a new task version. Orchestration code must still replay
the saved history of instances that have not finished.

The emulator accepts explicit task versions in numeric `Major[.Minor[.Patch]]`
form, such as `1.0`, rather than labels such as `v1`. Unversioned and versioned
handlers can share a name. To receive unversioned work, a worker must use a
service filter that matches the name regardless of version. That filter also
delivers other versions with the same name.

The worker checks its registered names and versions before running a handler.
If a version is not registered, the worker returns the work to the scheduler
without stopping or failing the instance. It waits briefly before returning the
work so it does not repeatedly receive and reject the same item in a tight loop.
Giving every registration an explicit version lets the service filter by
version before delivery.

Entity names are converted to lowercase. Entity keys keep their case. Lock
ordering compares UTF-16 code units to match .NET. Running this worker alongside
another language's SDK has not been tested.

Queries return one page per call. A continuation token identifies where the
next page starts. Pass it back unchanged with the same filters.
Missing instances and entities return `None`, not an empty payload.

## Worker limits

Worker timeouts and concurrency limits must be greater than zero.
`WorkerOptions` has these defaults:

| Option | Default |
| --- | ---: |
| `max_concurrent_orchestrations` | 32 |
| `max_concurrent_activities` | 64 |
| `max_concurrent_entities` | 64 |
| `rpc_timeout` | 30 seconds |
| `shutdown_timeout` | 30 seconds |
| `reconnect_delay` | 1 second |
| `max_history_events` | 100,000 |
| `max_history_bytes` | 64 MiB |
| `max_completion_bytes` | 4 MiB minus 64 KiB |

`max_completion_bytes` accepts 1 KiB through 4 MiB. It limits the entire encoded
Protocol Buffers response, including metadata and the completion token, not just
the JSON data. An activity response that exceeds the limit becomes a
non-retriable `ActivityResponseTooLarge` failure. An orchestration response that
exceeds it becomes an `OrchestratorResponseTooLarge` failure.

For an entity batch, the worker keeps enough space to report a failure for each
remaining operation. If an operation's result would exceed the limit, it returns
`EntityResponseTooLarge` and discards that operation's state changes and outgoing
actions. Reserving space for failures means an operation can be rejected before
the response uses every available byte.

If the existing state and required batch metadata cannot fit even with failure
results, the worker reports a configuration error and returns the work to the
scheduler. That batch cannot run with the configured response-size limit.
The worker does not silently discard state to fit the limit.

The transport accepts individual incoming gRPC messages up to 64 MiB and sends
messages up to 4 MiB. Worker history limits also apply to streamed history.
`HistoryOptions::max_events` defaults to 10,000 for client history reads.
Exceeding a history limit returns an error instead of an incomplete history.
The SDK does not move large payloads to blob storage automatically.

## Emulator behavior

The tests use this exact emulator image:

`mcr.microsoft.com/dts/dts-emulator@sha256:361323065a608d605f9d3ae56b854eb11f1c47fcc16845a37f948f03ca9c5fac`.

The following behavior was observed with that image. Azure deployments may
behave differently:

- After a worker disconnects abruptly, its work becomes available again after about three minutes.
- The dashboard can open before the gRPC service is ready to accept requests.
- Entity signals with the same request UUID are still delivered more than once.
- Activity tags are saved in `TaskScheduled` history but are missing from delivered activity requests. `ActivityContext::tags` contains only tags supplied by the service.
- Some Unicode entity keys produce an internal service error. Unit tests cover UTF-16 lock ordering; emulator lock tests use ASCII keys.
- The emulator can remove empty entities before a cleanup request, so cleanup may report zero removals.
- An entity with `exists=false` has no saved state, but may still have queued work or locks. `get_entity` returns `None` for it. Set `include_transient` in an entity query to include these entities.

## What has been tested

`scripts/verify.sh` runs tests against the emulator for worker restarts, lost
result acknowledgements, abrupt TCP disconnects, shutdown, entity locks, and
state rollback after failed operations. The tests use their own task hubs and
do not create Azure resources.

Local tests also cover Azure credentials, token refresh, token audiences,
task-hub headers, and TLS configuration. They do not test a live Azure service
or managed identity in an Azure-hosted application. Tests have not covered
workers from other language SDKs or production load and throughput.
