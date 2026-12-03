# Rerunning a .NET workflow after a detached launch starts a second detached instance

## Expected behavior

When a rerun retains a `DetachedWorkflowInstanceCreated` event from the source history, the detached launch is replayed using the recorded instance ID. The sidecar does not start another detached workflow. A rerun from an activity before the launch executes the launch again.

## Actual behavior

The rerun from the activity after the launch completes, but its history contains both the original and a new `DetachedWorkflowInstanceCreated` event. Both detached instances execute their activity, as confirmed by their workflow outputs and Aspire logs. The repro also runs the earlier rerun point as a control.

## Steps to reproduce

1. Clone [dapr-detached-rerun-repro](https://github.com/mtaghavi2005/dapr-detached-rerun-repro) and follow its local setup.
2. Run `dotnet run --project AppHost --launch-profile http`.
3. Send `curl -fsS -X POST http://localhost:5267/repro`.
4. Compare `source.originalDetachedId` with `after.detachedInstanceIds` and inspect `after.detachedRuns`.

The source workflow runs **Before** (event 0), launches a detached workflow (event 1), then fails intentionally in **After** (event 2). The repro calls `RerunWorkflowFromEventAsync` using event 2 and a new parent instance ID. It uses `context.NewGuid()` for the detached instance ID.

## Environment and evidence

- Dapr runtime and .NET Workflow SDK 1.19.0, self-hosted with Redis on macOS ARM64.
- Also observed with runtime 1.19.1 / SDK 1.19.0 and runtime 1.19.2 / SDK 1.19.1.
- [Observed response](https://github.com/mtaghavi2005/dapr-detached-rerun-repro/blob/main/docs/observed-1.19.0.json)
- [Workflow source](https://github.com/mtaghavi2005/dapr-detached-rerun-repro/blob/main/WorkflowService/Workflows.cs)
- [Detached workflow replay documentation](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-detached/)

The new parent instance produces a different deterministic ID for the same launch. The worker's matching of pending detached actions by instance ID may explain why the copied event fails to consume the pending action.

## Release Note

RELEASE NOTE: **FIX** Duplicate detached workflow starts when a rerun replays a recorded launch.
