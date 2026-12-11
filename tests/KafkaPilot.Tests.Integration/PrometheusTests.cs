using System.Diagnostics.Metrics;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using KafkaPilot.Infrastructure;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using Xunit;

namespace KafkaPilot.Tests.Integration;

/// <summary>A real Prometheus with its OTLP receiver, fed by the real .NET exporter.</summary>
public sealed class PrometheusFixture : IAsyncLifetime
{
    private readonly IContainer _prometheus = new ContainerBuilder("prom/prometheus:v3.17.0")
        .WithCommand("--config.file=/etc/prometheus/prometheus.yml", "--web.enable-otlp-receiver")
        .WithPortBinding(9090, true)
        .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(9090).ForPath("/-/ready")))
        .Build();

    public HttpClient Http { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        await _prometheus.StartAsync();
        var address = $"http://{_prometheus.Hostname}:{_prometheus.GetMappedPublicPort(9090)}/";
        Http = new HttpClient { BaseAddress = new Uri(address) };

        using var meter = new Meter("prometheus-test");
        var consumed = meter.CreateCounter<long>("kafkapilot.messages.consumed");
        var failures = meter.CreateCounter<long>("kafkapilot.processing.failures");
        var duration = meter.CreateHistogram<double>("kafkapilot.processing.duration", "s");
        using var provider = Sdk.CreateMeterProviderBuilder()
            .AddMeter(meter.Name)
            .AddOtlpExporter(o =>
            {
                o.Endpoint = new Uri(address + "api/v1/otlp/v1/metrics");
                o.Protocol = OtlpExportProtocol.HttpProtobuf;
            })
            .Build();

        KeyValuePair<string, object?> tag = new("consumer_group", "orders\"quoted");
        // rate() needs two samples of each series.
        for (var i = 0; i < 2; i++)
        {
            consumed.Add(100, tag);
            failures.Add(0, tag);
            duration.Record(0.2, tag);
            Assert.True(provider.ForceFlush());
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }

    public async ValueTask DisposeAsync()
    {
        Http?.Dispose();
        await _prometheus.DisposeAsync();
    }
}

public class PrometheusTests(PrometheusFixture prometheus) : IClassFixture<PrometheusFixture>
{
    [Fact]
    public async Task Reads_exported_metrics_and_leaves_unreported_ones_null()
    {
        var metrics = await new PrometheusMetricsSource(prometheus.Http)
            .GetAsync("orders\"quoted", TimeSpan.FromMinutes(5), TestContext.Current.CancellationToken);

        Assert.NotNull(metrics);
        Assert.True(metrics.ProcessedPerSecond > 0);
        Assert.Equal(0, metrics.FailuresPerSecond);       // reported as zero
        Assert.Null(metrics.RetriesPerSecond);            // never reported
        Assert.NotNull(metrics.ProcessingLatencyP95);
        Assert.Null(metrics.DependencyLatencyP95);
    }

    [Fact]
    public async Task Returns_null_for_a_group_with_no_metrics() =>
        Assert.Null(await new PrometheusMetricsSource(prometheus.Http)
            .GetAsync("not-instrumented", TimeSpan.FromMinutes(5), TestContext.Current.CancellationToken));
}
