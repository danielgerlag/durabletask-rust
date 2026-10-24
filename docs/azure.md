# Connect to Azure

You need an existing Durable Task Scheduler endpoint and task hub. The SDK does
not create Azure resources. These connection settings are covered by local
tests, but the SDK has not yet been tested against a live Azure deployment.

## Run an example with developer credentials

Give the account you use for development permission to run both client and worker
operations on the task hub. Use the scheduler's HTTPS endpoint, not the Azure
Resource Manager URL. Follow Microsoft's
[Durable Task Scheduler identity documentation](https://learn.microsoft.com/azure/durable-task/scheduler/durable-task-scheduler-identity).

Sign in with Azure CLI or Azure Developer CLI. Set the endpoint and task hub:

```sh
export DTS_ENDPOINT=https://YOUR-SCHEDULER-ENDPOINT
export DTS_TASK_HUB=YOUR-TASK-HUB
cargo run --locked --features azure --example sequence
```

The example uses `azure_identity::DeveloperToolsCredential` to sign in through
Azure CLI, falling back to Azure Developer CLI. Include `--features azure`:
without that feature, the examples reject HTTPS endpoints.

## Configure an application

Enable the `azure` feature on your `durabletask` dependency. Add `azure_identity`
version 1 if your application constructs credentials directly.

For local development, create a credential with
`azure_identity::DeveloperToolsCredential::new(None)`. Pass the returned
credential, endpoint, and task-hub name to `Connection::azure`.
For a hosted application, choose the Azure Identity managed identity or
workload identity provider supported by your host.

Do not put bearer tokens in task inputs or connection URLs. `Connection::azure`
requires HTTPS and checks the server certificate against the operating system's
trusted certificates. It adds the task-hub name and authorization token to
request headers.

For a sovereign cloud, such as Azure Government, set the identity provider's
authority URL through Azure Identity options. Call `Connection::with_token_audience`
with the scheduler's resource URI. The default token scope is
`https://durabletask.io/.default`. When a cached token has five minutes or less
remaining, the SDK requests a fresh token before sending another request.

To check the connection, call `Connection::check().await`. It sends an
authenticated Hello request to the scheduler. Success confirms connectivity and
access, not that every application task is registered or compatible.
