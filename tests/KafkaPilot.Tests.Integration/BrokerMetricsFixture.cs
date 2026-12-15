using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace KafkaPilot.Tests.Integration;

/// <summary>
/// The lab's broker image (deploy/kafka: Kafka plus the Prometheus JMX exporter) scraped by a real Prometheus,
/// with a topic whose first partition holds far more data than the other two.
/// </summary>
public sealed class BrokerMetricsFixture : IAsyncLifetime
{
    public const string SkewedTopic = "metrics-skew";
    private const int ChunkBytes = 100 * 1024;
    private const int Chunks = 40;

    /// <summary>Payload bytes in the big partition; the log is a little larger (batch headers).</summary>
    public const int BigPartitionBytes = ChunkBytes * Chunks;

    private INetwork? _network;
    private IContainer? _broker;
    private IContainer? _prometheus;
    private HttpClient? _http;

    public PrometheusMetricsSource Source { get; private set; } = null!;

    public string BootstrapServers { get; private set; } = "";

    public string PrometheusUrl { get; private set; } = "";

    public KafkaReader Reader { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        BuildBrokerImage();
        _network = new NetworkBuilder().Build();
        await _network.CreateAsync();

        var port = FreePort();
        var controller = FreePort();
        _broker = new ContainerBuilder("kafkapilot-broker-test")
            .WithNetwork(_network).WithNetworkAliases("broker")
            .WithPortBinding(port, port)
            .WithEnvironment("KAFKA_NODE_ID", "1")
            .WithEnvironment("KAFKA_PROCESS_ROLES", "broker,controller")
            .WithEnvironment("KAFKA_CONTROLLER_QUORUM_VOTERS", $"1@localhost:{controller}")
            .WithEnvironment("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .WithEnvironment("KAFKA_LISTENERS", $"HOST://:{port},CONTROLLER://:{controller}")
            .WithEnvironment("KAFKA_ADVERTISED_LISTENERS", $"HOST://localhost:{port}")
            .WithEnvironment("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "HOST:PLAINTEXT,CONTROLLER:PLAINTEXT")
            .WithEnvironment("KAFKA_INTER_BROKER_LISTENER_NAME", "HOST")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .WithEnvironment("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .WithEnvironment("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Kafka Server started"))
            .Build();
        try
        {
            await _broker.StartAsync();
        }
        catch (Exception e)
        {
            var (stdout, stderr) = await _broker.GetLogsAsync();
            throw new InvalidOperationException($"Broker with exporter did not start: {e.Message}\n{stdout}\n{stderr}", e);
        }

        // Same label shape as deploy/prometheus.yml; scraped often so the test does not wait on the lab's 15 s.
        const string config = """
            global:
              scrape_interval: 2s
            scrape_configs:
              - job_name: kafka
                static_configs:
                  - targets: ["broker:7071"]
                    labels: { broker_id: "1" }
            """;
        const UnixFileModes readable = UnixFileModes.UserRead | UnixFileModes.GroupRead | UnixFileModes.OtherRead;
        _prometheus = new ContainerBuilder("prom/prometheus:v3.17.0")
            .WithNetwork(_network)
            .WithCommand("--config.file=/etc/prometheus/prometheus.yml")
            .WithResourceMapping(Encoding.UTF8.GetBytes(config), FilePath.Of("/etc/prometheus/prometheus.yml"), 0, 0, readable)
            .WithPortBinding(9090, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(9090).ForPath("/-/ready")))
            .Build();
        await _prometheus.StartAsync();
        PrometheusUrl = $"http://{_prometheus.Hostname}:{_prometheus.GetMappedPublicPort(9090)}";
        _http = new HttpClient { BaseAddress = new Uri(PrometheusUrl + "/") };
        Source = new PrometheusMetricsSource(_http);

        BootstrapServers = $"localhost:{port}";
        var options = new KafkaClusterOptions { BootstrapServers = BootstrapServers };
        Reader = new KafkaReader(options, NullLogger<KafkaReader>.Instance);
        using var writer = new KafkaWriter(options, NullLogger<KafkaWriter>.Instance);
        await writer.CreateTopicAsync(SkewedTopic, 3, 1, new Dictionary<string, string>(), CancellationToken.None);
        var chunk = new byte[ChunkBytes];
        for (var i = 0; i < Chunks; i++)
        {
            await writer.ProduceAsync(SkewedTopic, 0, null, chunk, CancellationToken.None);
        }

        await writer.ProduceAsync(SkewedTopic, 1, null, new byte[1024], CancellationToken.None);
        await writer.ProduceAsync(SkewedTopic, 2, null, new byte[1024], CancellationToken.None);

        // rate() needs the counters to move between two scrapes, and the bulk above may have landed before the first one,
        // so each poll also appends a small record. The tests assert on each rate, so each must have been seen moving: the counters are
        // scraped separately and can be a scrape apart (a CI run once had the message rate but not yet the byte rate).
        try
        {
            await WaitUntilAsync(async () => await Trickle(writer) && (await Source.GetBrokersAsync(TimeSpan.FromMinutes(2), CancellationToken.None)) is [{ MessagesInPerSecond: > 0, BytesInPerSecond: > 0, BytesOutPerSecond: not null }]
                && (await Source.GetPartitionSizesAsync(CancellationToken.None)).Count(s => s.Id.Topic == SkewedTopic) == 3);
        }
        catch (TimeoutException e)
        {
            // What Prometheus saw is the only useful diagnosis: target health, and what the queries returned.
            var targets = await _http.GetStringAsync("api/v1/targets");
            var brokers = string.Join("; ", await Source.GetBrokersAsync(TimeSpan.FromMinutes(2), CancellationToken.None));
            var sizes = string.Join("; ", await Source.GetPartitionSizesAsync(CancellationToken.None));
            throw new InvalidOperationException($"{e.Message}\ntargets: {targets}\nbrokers: {brokers}\nsizes: {sizes}", e);
        }
    }

    private static async Task<bool> Trickle(KafkaWriter writer)
    {
        await writer.ProduceAsync(SkewedTopic, 1, null, new byte[1024], CancellationToken.None);
        return true;
    }

    public async ValueTask DisposeAsync()
    {
        _http?.Dispose();
        if (_prometheus is not null)
        {
            await _prometheus.DisposeAsync();
        }

        if (_broker is not null)
        {
            await _broker.DisposeAsync();
        }

        if (_network is not null)
        {
            await _network.DisposeAsync();
        }
    }

    // The Docker API build used by Testcontainers is the classic builder, which does not know ADD --checksum, so use the CLI as the lab does.
    private static void BuildBrokerImage()
    {
        var directory = AppContext.BaseDirectory;
        while (!File.Exists(Path.Combine(directory, "KafkaPilot.sln")))
        {
            directory = Path.GetDirectoryName(directory) ?? throw new InvalidOperationException("KafkaPilot.sln not found above the test binaries.");
        }

        var info = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        info.ArgumentList.Add("build");
        info.ArgumentList.Add("--quiet");
        info.ArgumentList.Add("--tag");
        info.ArgumentList.Add("kafkapilot-broker-test");
        info.ArgumentList.Add(Path.Combine(directory, "deploy", "kafka"));
        using var process = Process.Start(info)!;
        var error = process.StandardError.ReadToEndAsync();
        process.StandardOutput.ReadToEnd();
        process.WaitForExit();
        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker build of deploy/kafka failed ({process.ExitCode}): {error.Result}");
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while (true)
        {
            try
            {
                if (await condition())
                {
                    return;
                }
            }
            catch (HttpRequestException)
            {
                // Prometheus is up but may not have answered a query yet.
            }

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("Prometheus did not report the broker's metrics within 120 s.");
            }

            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
