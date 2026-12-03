using CommunityToolkit.Aspire.Hosting.Dapr;

var builder = DistributedApplication.CreateBuilder(args);
var daprDirectory = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "..", "dapr"));

builder.AddProject<Projects.WorkflowService>("workflow-service", launchProfileName: null)
    .WithHttpEndpoint(port: 5267, targetPort: 5267, name: "http", isProxied: false)
    .WithDaprSidecar(new DaprSidecarOptions
    {
        AppId = "detached-rerun-repro",
        AppPort = 5267,
        DaprHttpPort = 3527,
        DaprGrpcPort = 55067,
        RuntimePath = builder.Configuration["Dapr:RuntimePath"],
        PlacementHostAddress = builder.Configuration["Dapr:PlacementAddress"] ?? "localhost:50005",
        SchedulerHostAddress = builder.Configuration["Dapr:SchedulerAddress"] ?? "localhost:50006",
        ResourcesPaths = [Path.Combine(daprDirectory, "components")],
        Config = Path.Combine(daprDirectory, "config.yaml"),
    });

builder.Build().Run();
