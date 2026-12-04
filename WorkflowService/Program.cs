using System.Diagnostics;
using Dapr.DurableTask.Protobuf;
using Dapr.Workflow;
using Dapr.Workflow.Client;
using Grpc.Net.Client;
using OpenTelemetry.Logs;
using OpenTelemetry.Trace;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddOpenApi();
builder.Services.AddDaprWorkflow(options =>
{
    options.RegisterWorkflow<ParentWorkflow>();
    options.RegisterWorkflow<DetachedWorkflow>();
    options.RegisterActivity<ProbeActivity>();
});
builder.Logging.AddOpenTelemetry(options =>
{
    options.IncludeFormattedMessage = true;
    options.AddOtlpExporter();
});
builder.Services.AddOpenTelemetry().WithTracing(tracing => tracing
    .AddAspNetCoreInstrumentation()
    .AddSource("Dapr.Workflow")
    .AddSource(ProbeActivity.Telemetry.Name)
    .AddOtlpExporter());

var app = builder.Build();
app.MapOpenApi();
app.MapScalarApiReference(options => options.DisableAgent());
app.MapGet("/", () => Results.Text("Use Scalar at /scalar/v1 to run the detached-workflow rerun reproduction."));
app.MapPost("/repro", RunRepro)
    .WithSummary("Run both rerun scenarios");
app.MapPost("/repro/before", (DaprWorkflowClient client, IConfiguration configuration, ILoggerFactory loggerFactory, CancellationToken cancellation) =>
    RunScenario(client, configuration, loggerFactory, cancellation, RerunScenario.Before))
    .WithSummary("Run the control: rerun before the detached launch");
app.MapPost("/repro/after", (DaprWorkflowClient client, IConfiguration configuration, ILoggerFactory loggerFactory, CancellationToken cancellation) =>
    RunScenario(client, configuration, loggerFactory, cancellation, RerunScenario.After))
    .WithSummary("Reproduce the bug: rerun after the detached launch");
app.Run();

static Task<IResult> RunRepro(
    DaprWorkflowClient client,
    IConfiguration configuration,
    ILoggerFactory loggerFactory,
    CancellationToken requestAborted) =>
    RunScenario(client, configuration, loggerFactory, requestAborted, RerunScenario.Both);

static async Task<IResult> RunScenario(
    DaprWorkflowClient client,
    IConfiguration configuration,
    ILoggerFactory loggerFactory,
    CancellationToken requestAborted,
    RerunScenario scenario)
{
    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(requestAborted);
    timeout.CancelAfter(TimeSpan.FromSeconds(45));
    var cancellation = timeout.Token;

    var grpcPort = configuration["DAPR_GRPC_PORT"]
        ?? throw new InvalidOperationException("Run the worker with its Dapr sidecar through AppHost.");
    using var channel = GrpcChannel.ForAddress($"http://127.0.0.1:{grpcPort}");
    var history = new TaskHubSidecarService.TaskHubSidecarServiceClient(channel);
    var logger = loggerFactory.CreateLogger("Repro");

    var sourceId = $"source-{Guid.NewGuid():N}";
    await client.ScheduleNewWorkflowAsync(nameof(ParentWorkflow), sourceId);
    var sourceState = await client.WaitForWorkflowCompletionAsync(sourceId, false, cancellation);
    if (sourceState.RuntimeStatus != WorkflowRuntimeStatus.Failed)
    {
        return Results.Problem($"Expected the source to fail. Actual status: {sourceState.RuntimeStatus}.");
    }

    var sourceHistory = await ReadHistory(sourceId);
    var launch = sourceHistory.Single(entry => entry.DetachedWorkflowInstanceCreated is not null);
    var originalDetachedId = launch.DetachedWorkflowInstanceCreated.InstanceId;
    var schedules = sourceHistory.Where(entry => entry.TaskScheduled?.Name == nameof(ProbeActivity)).ToArray();
    await client.WaitForWorkflowCompletionAsync(originalDetachedId, false, cancellation);
    var rerunBefore = scenario is RerunScenario.Before or RerunScenario.Both
        ? await Rerun(schedules[0].EventId, "before")
        : null;
    var rerunAfter = scenario is RerunScenario.After or RerunScenario.Both
        ? await Rerun(schedules[1].EventId, "after")
        : null;
    var duplicate = rerunAfter is not null && rerunAfter.DetachedInstanceIds.Contains(originalDetachedId)
        && rerunAfter.DetachedRuns.Any(run => run.InstanceId != originalDetachedId
            && run.ActivityOutput == $"detached:{run.InstanceId}");

    var source = new { instanceId = sourceId, status = sourceState.RuntimeStatus.ToString(), detachedEventId = launch.EventId, originalDetachedId };
    if (scenario == RerunScenario.Before)
    {
        return Results.Ok(new { source, rerunBefore });
    }

    logger.LogInformation(
        "Source {SourceId} launched {OriginalDetachedId}. Rerun {RerunId} from event {EventId} has detached instances {DetachedIds}",
        sourceId, originalDetachedId, rerunAfter!.InstanceId, rerunAfter.EventId, string.Join(", ", rerunAfter.DetachedInstanceIds));
    if (scenario == RerunScenario.After)
    {
        return Results.Ok(new { reproduced = duplicate, source, rerunAfter });
    }

    return Results.Ok(new
    {
        reproduced = duplicate,
        source,
        rerunBefore,
        rerunAfter,
    });

    async Task<HistoryEvent[]> ReadHistory(string id)
    {
        var response = await history.GetInstanceHistoryAsync(
            new GetInstanceHistoryRequest { InstanceId = id }, cancellationToken: cancellation);
        return response.Events.ToArray();
    }

    async Task<RerunResult> Rerun(int eventId, string point)
    {
        var id = $"rerun-{point}-{sourceId}";
        await client.RerunWorkflowFromEventAsync(sourceId, (uint)eventId,
            new RerunWorkflowFromEventOptions { NewInstanceId = id }, cancellation);
        var state = await client.WaitForWorkflowCompletionAsync(id, false, cancellation);
        var events = await ReadHistory(id);
        var detachedIds = events
            .Where(entry => entry.DetachedWorkflowInstanceCreated is not null)
            .Select(entry => entry.DetachedWorkflowInstanceCreated.InstanceId)
            .Distinct()
            .ToArray();

        // A terminal child with activity output proves it actually ran.
        var detachedRuns = new List<DetachedRun>();
        foreach (var detachedId in detachedIds)
        {
            var detachedState = await client.WaitForWorkflowCompletionAsync(detachedId, true, cancellation);
            detachedRuns.Add(new DetachedRun(
                detachedId, detachedState.RuntimeStatus.ToString(), detachedState.ReadOutputAs<string>()));
        }

        return new RerunResult(id, eventId, state.RuntimeStatus.ToString(), detachedIds, detachedRuns);
    }
}

internal enum RerunScenario { Before, After, Both }

internal sealed record RerunResult(
    string InstanceId, int EventId, string Status, string[] DetachedInstanceIds, List<DetachedRun> DetachedRuns);

internal sealed record DetachedRun(string InstanceId, string Status, string? ActivityOutput);
