using System.Diagnostics.Metrics;
using Confluent.Kafka;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

// Laboratory traffic generator. The settings endpoint is unauthenticated: never expose it.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<ProducerSettings>();
builder.Services.AddHostedService<TrafficGenerator>();
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService("demo-producer"))
    .WithMetrics(m => m.AddMeter(TrafficGenerator.MeterName).AddOtlpExporter());

var app = builder.Build();
app.MapGet("/settings", (ProducerSettings s) => s);
app.MapPost("/settings", (ProducerSettings s, int? ratePerSecond, double? hotKeyShare) =>
{
    if (ratePerSecond is < 0 or > 5000 || hotKeyShare is < 0 or > 1)
    {
        return Results.BadRequest("ratePerSecond 0-5000, hotKeyShare 0-1");
    }

    s.RatePerSecond = ratePerSecond ?? s.RatePerSecond;
    s.HotKeyShare = hotKeyShare ?? s.HotKeyShare;
    return Results.Ok(s);
});
app.Run();

internal sealed class ProducerSettings(IConfiguration configuration)
{
    public int RatePerSecond { get; set; } = configuration.GetValue("Producer:RatePerSecond", 20);

    /// <summary>Share of orders sent with one key, and so to one partition.</summary>
    public double HotKeyShare { get; set; }
}

internal sealed class TrafficGenerator(ProducerSettings settings, IConfiguration configuration) : BackgroundService
{
    public const string MeterName = "KafkaPilot.Demo.Producer";
    private static readonly Counter<long> Produced = new Meter(MeterName).CreateCounter<long>("kafkapilot.messages.produced");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
        }).Build();

        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(100));
        var due = 0.0;
        long sequence = 0;
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            for (due += settings.RatePerSecond / 10.0; due >= 1; due--)
            {
                sequence++;
                Send(producer, "orders", Random.Shared.NextDouble() < settings.HotKeyShare ? "hot-customer" : $"order-{sequence}", sequence);

                // Quieter side topics.
                if (sequence % 4 == 0)
                {
                    Send(producer, "payments", $"order-{sequence}", sequence);
                }

                if (sequence % 5 == 0)
                {
                    Send(producer, "notifications", $"order-{sequence}", sequence);
                }
            }
        }

        producer.Flush(TimeSpan.FromSeconds(5));
    }

    private static void Send(IProducer<string, string> producer, string topic, string key, long id) =>
        producer.Produce(topic, new Message<string, string> { Key = key, Value = $$"""{"id":{{id}}}""" }, report =>
        {
            if (!report.Error.IsError)
            {
                Produced.Add(1, new KeyValuePair<string, object?>("topic", report.Topic));
            }
        });
}
