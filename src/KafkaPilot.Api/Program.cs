using System.Text.Json.Serialization;
using Confluent.Kafka;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

var builder = WebApplication.CreateBuilder(args);
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));

var database = builder.Configuration["KafkaPilot:Database:ConnectionString"]
    ?? throw new InvalidOperationException("Set KafkaPilot__Database__ConnectionString.");

builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Kafka").Get<KafkaClusterOptions>() ?? new KafkaClusterOptions());
builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:History").Get<HistoryOptions>() ?? new HistoryOptions());
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<IKafkaReader, KafkaReader>();
builder.Services.AddDbContextFactory<HistoryDbContext>(o => o.UseNpgsql(database));
builder.Services.AddSingleton<LagHistoryStore>();
builder.Services.AddSingleton<ILagHistoryStore>(services => services.GetRequiredService<LagHistoryStore>());
builder.Services.AddSingleton<DiagnosticStore>();
builder.Services.AddSingleton<AuditStore>();
if (builder.Configuration["KafkaPilot:Prometheus:Url"] is { Length: > 0 } prometheus)
{
    builder.Services.AddSingleton<IConsumerMetricsSource>(new PrometheusMetricsSource(
        new HttpClient { BaseAddress = new Uri(prometheus.TrimEnd('/') + "/"), Timeout = TimeSpan.FromSeconds(10) }));
}

builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Trend").Get<TrendOptions>() ?? new TrendOptions());
builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Diagnostics").Get<DiagnosticOptions>() ?? new DiagnosticOptions());
builder.Services.AddSingleton(services => DiagnosticEngine.Default(services.GetRequiredService<DiagnosticOptions>()));
builder.Services.AddSingleton(services => new EvidenceCollector(
    services.GetRequiredService<IKafkaReader>(), services.GetRequiredService<TimeProvider>(), services.GetRequiredService<TrendOptions>(),
    services.GetRequiredService<DiagnosticOptions>(), services.GetRequiredService<KafkaClusterOptions>().Name,
    services.GetRequiredService<ILagHistoryStore>(), services.GetService<IConsumerMetricsSource>()));
builder.Services.AddSingleton<LagCollector>();
builder.Services.AddHostedService(services => services.GetRequiredService<LagCollector>());
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService("kafkapilot-api"))
    .WithMetrics(m => m.AddMeter(LagCollector.MeterName).AddOtlpExporter());
builder.Services.AddHealthChecks().AddCheck<DatabaseHealthCheck>("database")
    .AddCheck<CollectorHealthCheck>("collector");

var app = builder.Build();

await using (var db = await app.Services.GetRequiredService<IDbContextFactory<HistoryDbContext>>().CreateDbContextAsync())
{
    await db.Database.MigrateAsync();
}

app.MapHealthChecks("/health");

// Development only: these endpoints have no authentication. Keep them on localhost.
var diagnostics = app.MapGroup("/diagnostics");
diagnostics.MapGet("/cluster", (EvidenceCollector collector, DiagnosticEngine engine, CancellationToken ct) =>
    Diagnose(async () =>
    {
        var (context, gaps) = await collector.CollectClusterAsync(ct);
        return Results.Ok(engine.Run(context, gaps));
    }));
diagnostics.MapGet("/groups/{groupId}", (string groupId, int? minutes, EvidenceCollector collector, DiagnosticEngine engine, CancellationToken ct) =>
    Diagnose(async () =>
    {
        var (context, gaps) = await collector.CollectGroupAsync(groupId, TimeSpan.FromMinutes(minutes ?? 15), ct);
        return Results.Ok(engine.Run(context, gaps));
    }, groupId, minutes));
diagnostics.MapGet("/groups/{groupId}/report", (string groupId, int? minutes, EvidenceCollector collector, DiagnosticEngine engine, DiagnosticStore store, KafkaClusterOptions cluster, CancellationToken ct) =>
    Diagnose(async () =>
    {
        var (context, gaps) = await collector.CollectGroupAsync(groupId, TimeSpan.FromMinutes(minutes ?? 15), ct);
        var run = engine.Run(context, gaps);
        var report = IncidentReport.From(run, context);
        var (_, reportId) = await store.SaveAsync(cluster.Name, run, new(report.Title, report.Markdown, report.ToJson()), ct);
        return Results.Ok(report with { StoredId = reportId });
    }, groupId, minutes));
await app.RunAsync();

static async Task<IResult> Diagnose(Func<Task<IResult>> run, string? groupId = null, int? minutes = null)
{
    if (groupId is not null && !InputRules.IsValidGroup(groupId))
    {
        return Results.BadRequest("Invalid consumer group id.");
    }

    if (minutes is < 1 or > 1440)
    {
        return Results.BadRequest("minutes must be between 1 and 1440.");
    }

    try
    {
        return await run();
    }
    catch (ResourceNotFoundException e)
    {
        return Results.NotFound(e.Message);
    }
    catch (KafkaException e)
    {
        return Results.Problem($"Kafka request failed: {e.Error.Code}", statusCode: StatusCodes.Status503ServiceUnavailable);
    }
}

/// <summary>Healthy when the history database accepts connections.</summary>
internal sealed class DatabaseHealthCheck(IDbContextFactory<HistoryDbContext> contexts) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.Database.CanConnectAsync(cancellationToken) ? HealthCheckResult.Healthy() : HealthCheckResult.Unhealthy();
    }
}

/// <summary>Unhealthy when lag snapshots have stopped.</summary>
internal sealed class CollectorHealthCheck(LagCollector collector) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(collector.IsCurrent ? HealthCheckResult.Healthy() : HealthCheckResult.Unhealthy("Lag collection has stalled."));
}
