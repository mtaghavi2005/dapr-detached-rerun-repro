using System.Diagnostics;
using Dapr.DurableTask.Protobuf;
using Dapr.Workflow;
using Dapr.Workflow.Client;
using Grpc.Net.Client;
using OpenTelemetry.Logs;
using OpenTelemetry.Trace;

var builder = WebApplication.CreateBuilder(args);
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
    .AddSource(ProbeActivity.Telemetry.Name)
    .AddOtlpExporter());

var app = builder.Build();
app.MapGet("/", () => Results.Text("Send POST /repro to run the detached-workflow rerun reproduction."));
app.MapPost("/repro", RunRepro);
app.Run();

static async Task<IResult> RunRepro(
    DaprWorkflowClient client,
    IConfiguration configuration,
    ILoggerFactory loggerFactory,
    CancellationToken requestAborted)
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
    var before = await Rerun(schedules[0].EventId, "before");
    var after = await Rerun(schedules[1].EventId, "after");
    var duplicate = after.DetachedInstanceIds.Contains(originalDetachedId)
        && after.DetachedRuns.Any(run => run.InstanceId != originalDetachedId
            && run.ActivityOutput == $"detached:{run.InstanceId}");

    logger.LogInformation(
        "Source {SourceId} launched {OriginalDetachedId}. Rerun {RerunId} from event {EventId} has detached instances {DetachedIds}",
        sourceId, originalDetachedId, after.InstanceId, after.EventId, string.Join(", ", after.DetachedInstanceIds));
    return Results.Ok(new
    {
        reproduced = duplicate,
        source = new { instanceId = sourceId, status = sourceState.RuntimeStatus.ToString(), detachedEventId = launch.EventId, originalDetachedId },
        before,
        after,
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

internal sealed record RerunResult(
    string InstanceId, int EventId, string Status, string[] DetachedInstanceIds, List<DetachedRun> DetachedRuns);

internal sealed record DetachedRun(string InstanceId, string Status, string? ActivityOutput);
