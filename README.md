# Dapr detached workflow rerun repro

Plain Dapr Workflow + Aspire. Rerunning the parent from an activity after a detached launch can start a second detached workflow.

## Main process flow

The source workflow can be represented as the following BPMN-style process. The call activity starts the detached workflow and immediately continues; it does not wait for the detached workflow to finish.

```mermaid
flowchart LR
    subgraph Parent["Main process: ParentWorkflow"]
        direction LR
        Start((Start)) --> Before["Service task: Before<br/>event 0"]
        Before --> Launch[["Call activity: start detached A<br/>event 1"]]
        Launch --> After["Service task: After<br/>event 2"]
        After --> Failed((Failed))
    end

    subgraph Detached["Independent process: DetachedWorkflow A"]
        direction LR
        ChildStart((Start)) --> Probe["Service task: Detached"]
        Probe --> ChildEnd((End))
    end

    Launch -. "starts, without waiting" .-> ChildStart
```

The source deliberately fails in **After**. Each separate API creates a fresh source and reruns it once: the **Before** control starts a new detached workflow because its rerun point is before the launch; the **After** scenario checks whether the recorded launch is replayed without starting another workflow.

## Expected behavior

```mermaid
flowchart LR
    subgraph Parent["Rerun process: ParentWorkflow"]
        direction LR
        Start((Start)) --> Before["Service task: Before<br/>replayed from history"]
        Before --> Launch[["Call activity: detached A<br/>replayed from history"]]
        Launch --> After["Service task: After<br/>rerun from event 2"]
        After --> End((End))
    end

    subgraph Detached["Independent process: DetachedWorkflow A"]
        direction LR
        ChildStart((Start)) --> Probe["Service task: Detached"]
        Probe --> ChildEnd((End))
    end

    Launch -. "references existing A; no new start" .-> ChildStart
    RerunPoint["Rerun starts from event 2"] -.-> After
    classDef rerunPoint fill:#fff3bf,stroke:#b7791f,stroke-width:3px,color:#1a1a1a;
    class After,RerunPoint rerunPoint
```

The retained launch is replayed using A's recorded instance ID; it does not execute A again or start another detached workflow.

## Current behavior

```mermaid
flowchart LR
    subgraph Parent["Rerun process: ParentWorkflow"]
        direction LR
        Start((Start)) --> Before["Service task: Before<br/>replayed from history"]
        Before --> Launch[["Call activity: detached A<br/>retained in history"]]
        Launch --> After["Service task: After<br/>rerun from event 2"]
        After --> End((End))
    end

    subgraph Original["Independent process: DetachedWorkflow A"]
        direction LR
        OriginalStart((Start)) --> OriginalProbe["Service task: Detached"]
        OriginalProbe --> OriginalEnd((End))
    end

    subgraph Duplicate["Independent process: DetachedWorkflow C"]
        direction LR
        DuplicateStart((Start)) --> DuplicateProbe["Service task: Detached"]
        DuplicateProbe --> DuplicateEnd((End))
    end

    Launch -. "references existing A" .-> OriginalStart
    Launch -. "also starts C" .-> DuplicateStart
    RerunPoint["Rerun starts from event 2"] -.-> After
    classDef rerunPoint fill:#fff3bf,stroke:#b7791f,stroke-width:3px,color:#1a1a1a;
    class After,RerunPoint rerunPoint
```

The original A and the newly launched C both have completed activity output. This was reproduced locally with Dapr runtime 1.19.3 and Workflow SDK 1.19.0.

## Run locally

Requires the .NET 10 SDK, the Dapr CLI, and Docker. For a fresh local Dapr installation:

```sh
dapr init --runtime-version 1.19.0
```

The worker pins Dapr Workflow SDK 1.19.0. If Dapr is already initialized, check your runtime with `dapr --version`.

```sh
dotnet run --project AppHost --launch-profile http
```

Open the Aspire dashboard using the URL printed in the terminal. If a browser asks for a token, use that complete URL, including its login query string. Once the worker and sidecar are running, open [Scalar](http://localhost:5267/scalar/v1) and use **Test Request** on either endpoint:

```sh
curl -fsS -X POST http://localhost:5267/repro/before  # control
curl -fsS -X POST http://localhost:5267/repro/after   # bug reproduction
```

Each request has its own source workflow and trace. The combined `POST /repro` endpoint remains available for running both reruns against the same source.

### How to identify the duplicate

For `POST /repro/after`, compare `source.originalDetachedId` with `rerunAfter.detachedInstanceIds`. If `reproduced` is `true`, the latter contains the original ID and an unexpected new ID, and `rerunAfter.detachedRuns` shows the activity output from both. The source's failed status is intentional.

The [observed response](docs/observed-1.19.0.json) is from the combined `POST /repro` endpoint:

| Result | Detached instance ID | Meaning |
|---|---|---|
| `source.originalDetachedId` | `5e4d54fdb1a951af99bfa912fe40583a` | Original detached workflow A |
| `rerunBefore.detachedInstanceIds` | `068f3d2a1150507e88cedadad3d75d34` | Expected new workflow B from the control rerun |
| `rerunAfter.detachedInstanceIds` | `5e4d54fdb1a951af99bfa912fe40583a`, `e894649ba3bb550d8a2d9463c869f11a` | Original A **and unexpected new workflow C** |

**The bug is the second ID in `rerunAfter`:** its `detachedRuns` shows that both A and C completed their detached activity. IDs change on each request; compare the values within the same response. The source's failed status is intentional.

In Aspire, filter **Structured Logs** by `Executed detached` and use the trace ID for the request to isolate its entries. For `/repro/before`, expect the original A and control B. For `/repro/after`, expect only A, but the bug produces A and C. Match the IDs against the response; IDs differ between requests. Under **Traces**, open the relevant request and look for the Dapr.Workflow `WorkflowActivity ProbeActivity` spans and the custom `probe.detached` spans.

[Observed output](docs/observed-1.19.0.json)
