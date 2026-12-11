using KafkaPilot.DemoConsumer;
using Npgsql;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

// Laboratory consumer with injectable faults. The settings endpoint is unauthenticated: never expose it.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<ConsumerSettings>();
if (builder.Configuration["Database:ConnectionString"] is { Length: > 0 } database)
{
    builder.Services.AddSingleton(NpgsqlDataSource.Create(database));
}

builder.Services.AddHostedService<Worker>();
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService(builder.Configuration["Consumer:Group"] ?? "demo-consumer"))
    .WithMetrics(m => m.AddMeter(Worker.MeterName).AddOtlpExporter());

var app = builder.Build();
app.MapGet("/settings", (ConsumerSettings s) => s);
app.MapPost("/settings", (ConsumerSettings s, int? processingMs, double? failureRate, int? databaseDelayMs) =>
{
    if (processingMs is < 0 or > 10000 || failureRate is < 0 or > 1 || databaseDelayMs is < 0 or > 10000)
    {
        return Results.BadRequest("processingMs 0-10000, failureRate 0-1, databaseDelayMs 0-10000");
    }

    s.ProcessingMs = processingMs ?? s.ProcessingMs;
    s.FailureRate = failureRate ?? s.FailureRate;
    s.DatabaseDelayMs = databaseDelayMs ?? s.DatabaseDelayMs;
    return Results.Ok(s);
});
app.Run();
