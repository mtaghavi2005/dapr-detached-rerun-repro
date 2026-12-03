using System.Diagnostics;
using Dapr.Workflow;

public sealed class ParentWorkflow : Workflow<object?, string>
{
    public override async Task<string> RunAsync(WorkflowContext context, object? input)
    {
        await context.CallActivityAsync<string>(nameof(ProbeActivity), "before");
        await context.ScheduleNewDetachedWorkflowAsync(
            nameof(DetachedWorkflow), instanceId: context.NewGuid().ToString("N"));
        return await context.CallActivityAsync<string>(nameof(ProbeActivity), "after");
    }
}

public sealed class DetachedWorkflow : Workflow<object?, string>
{
    public override Task<string> RunAsync(WorkflowContext context, object? input) =>
        context.CallActivityAsync<string>(nameof(ProbeActivity), "detached");
}

public sealed class ProbeActivity(ILogger<ProbeActivity> logger) : WorkflowActivity<string, string>
{
    internal static readonly ActivitySource Telemetry = new("DetachedRerunRepro");

    public override Task<string> RunAsync(WorkflowActivityContext context, string input)
    {
        var output = $"{input}:{context.InstanceId}";
        using var span = Telemetry.StartActivity($"probe.{input}");
        span?.SetTag("workflow.instance.id", context.InstanceId);
        logger.LogInformation("Executed {Step} in workflow instance {InstanceId}", input, context.InstanceId);

        if (input == "after" && context.InstanceId.StartsWith("source-", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Intentional failure after the detached workflow was launched.");
        }

        return Task.FromResult(output);
    }
}
