# Dapr detached workflow rerun repro

Plain Dapr Workflow + Aspire. Rerunning the parent from an activity after a detached launch can start a second detached workflow.

```mermaid
flowchart LR
    A["Before · event 0"] --> B["Launch detached workflow · event 1"]
    B --> C["After · event 2 · source fails"]
    B -.-> D["Detached workflow executes independently"]
```

## Run locally

Requires the .NET 10 SDK, the Dapr CLI, and Docker. For a fresh local Dapr installation:

```sh
dapr init --runtime-version 1.19.0
```

The worker pins Dapr Workflow SDK 1.19.0. If Dapr is already initialized, check your runtime with `dapr --version`.

```sh
dotnet run --project AppHost --launch-profile http
```

Open the Aspire dashboard using the URL printed in the terminal. If a browser asks for a token, use that complete URL, including its login query string. Once the worker and sidecar are running, send:

```sh
curl -fsS -X POST http://localhost:5267/repro
```

The response compares reruns from **Before** (event 0) and **After** (event 2). A response with `reproduced: true` shows that the **After** rerun retained the original launch and also started a new detached instance. `after.detachedRuns` includes the activity output from both instances.

In Aspire, filter **Structured Logs** by `Executed detached` and compare the instance IDs. Under **Traces**, open `POST /repro` and look for the `probe.detached` activity spans.

[Observed output](docs/observed-1.19.0.json) · [Upstream issue draft](docs/dapr-issue.md)
