using System.Diagnostics;
using System.Diagnostics.Metrics;
using Confluent.Kafka;
using Npgsql;

namespace KafkaPilot.DemoConsumer;

/// <summary>Behaviour that can be changed while running.</summary>
internal sealed class ConsumerSettings(IConfiguration configuration)
{
    public int ProcessingMs { get; set; } = configuration.GetValue("Consumer:ProcessingMs", 10);
    public double FailureRate { get; set; }
    public int DatabaseDelayMs { get; set; }
}

/// <summary>At-least-once consumer: an offset is stored only after processing or dead-lettering.</summary>
internal sealed class Worker(ConsumerSettings settings, IConfiguration configuration, ILogger<Worker> logger, NpgsqlDataSource? database = null)
    : BackgroundService
{
    public const string MeterName = "KafkaPilot.Demo.Consumer";
    private const int Attempts = 3;

    private static readonly Meter Meter = new(MeterName);
    private static readonly Counter<long> Consumed = Meter.CreateCounter<long>("kafkapilot.messages.consumed");
    private static readonly Counter<long> Failures = Meter.CreateCounter<long>("kafkapilot.processing.failures");
    private static readonly Counter<long> Retries = Meter.CreateCounter<long>("kafkapilot.processing.retries");
    private static readonly Counter<long> Rebalances = Meter.CreateCounter<long>("kafkapilot.rebalances");
    private static readonly Histogram<double> Processing = Duration("kafkapilot.processing.duration");
    private static readonly Histogram<double> Dependency = Duration("kafkapilot.dependency.duration");

    private static Histogram<double> Duration(string name) => Meter.CreateHistogram(name, "s", advice: new InstrumentAdvice<double>
    {
        HistogramBucketBoundaries = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
    });

    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        var group = configuration["Consumer:Group"] ?? "order-processing";
        var topic = configuration["Consumer:Topic"] ?? "orders";
        var servers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";
        KeyValuePair<string, object?>[] tags = [new("consumer_group", group), new("topic", topic)];

        // Publish zero now, so "no failures" is distinguishable from "not instrumented".
        Failures.Add(0, tags);
        Retries.Add(0, tags);
        Rebalances.Add(0, tags);

        using var deadLetters = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = servers }).Build();
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = servers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoOffsetStore = false,
        })
            .SetPartitionsAssignedHandler((_, _) => Rebalances.Add(1, tags))
            .Build();
        consumer.Subscribe(topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string> record;
                try
                {
                    record = consumer.Consume(stoppingToken);
                }
                catch (ConsumeException e)
                {
                    logger.LogWarning("Consume failed: {Reason}", e.Error.Reason);
                    await Task.Delay(1000, stoppingToken);
                    continue;
                }

                await HandleAsync(record, deadLetters, tags, stoppingToken);

                try
                {
                    consumer.StoreOffset(record);
                }
                catch (KafkaException e)
                {
                    // The partition was revoked while processing; its new owner will redeliver.
                    logger.LogWarning("Offset not stored: {Reason}", e.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // shutting down
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task HandleAsync(ConsumeResult<string, string> record, IProducer<string, string> deadLetters,
        KeyValuePair<string, object?>[] tags, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                await ProcessAsync(tags, cancellationToken);
                Consumed.Add(1, tags);
                return;
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                var type = e.GetType().Name;
                Failures.Add(1, [.. tags, new("error_type", type)]);
                logger.LogWarning("Processing {Topic}[{Partition}]@{Offset} failed with {ErrorType}, attempt {Attempt}",
                    record.Topic, record.Partition.Value, record.Offset.Value, type, attempt);
                if (attempt == Attempts)
                {
                    await deadLetters.ProduceAsync($"{record.Topic}-dlq", new Message<string, string>
                    {
                        Key = record.Message.Key,
                        Value = record.Message.Value,
                        Headers = new Headers { { "error-type", System.Text.Encoding.UTF8.GetBytes(type) } },
                    }, cancellationToken);
                    return;
                }

                Retries.Add(1, tags);
            }
            finally
            {
                Processing.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
            }
        }
    }

    private async Task ProcessAsync(KeyValuePair<string, object?>[] tags, CancellationToken cancellationToken)
    {
        await Task.Delay(settings.ProcessingMs, cancellationToken);

        if (database is not null)
        {
            // A real round trip; the injected delay is spent inside PostgreSQL.
            var started = Stopwatch.GetTimestamp();
            await using var command = database.CreateCommand("select pg_sleep($1)");
            command.Parameters.AddWithValue(settings.DatabaseDelayMs / 1000.0);
            await command.ExecuteNonQueryAsync(cancellationToken);
            Dependency.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
        }

        if (Random.Shared.NextDouble() < settings.FailureRate)
        {
            throw Random.Shared.Next(2) == 0 ? new TimeoutException("injected") : new InvalidOperationException("injected");
        }
    }
}
