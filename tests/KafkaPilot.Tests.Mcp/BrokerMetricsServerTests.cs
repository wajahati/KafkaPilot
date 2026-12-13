using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using KafkaPilot.Tests.Integration;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

/// <summary>
/// The real server process pointed at a broker with the JMX exporter and at the Prometheus that scrapes it,
/// configured by environment variables like a user would, and called through MCP.
/// </summary>
public class BrokerMetricsServerTests(BrokerMetricsFixture fixture) : IClassFixture<BrokerMetricsFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<McpClient> StartAsync(bool withPrometheus)
    {
        var env = new Dictionary<string, string?> { ["KafkaPilot__Kafka__BootstrapServers"] = fixture.BootstrapServers };
        if (withPrometheus)
        {
            env["KafkaPilot__Prometheus__Url"] = fixture.PrometheusUrl;
        }

        return await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = env,
        }), cancellationToken: Ct);
    }

    private static string Text(CallToolResult result) => result.StructuredContent?.GetRawText() ?? string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));

    [Fact]
    public async Task Cluster_metrics_include_what_the_broker_reports_when_prometheus_is_configured()
    {
        await using var client = await StartAsync(withPrometheus: true);

        var result = await client.CallToolAsync("get_cluster_metrics", new Dictionary<string, object?> { ["minutes"] = 2 }, cancellationToken: Ct);

        Assert.True(result.IsError != true, Text(result));
        var broker = Assert.Single(result.StructuredContent!.Value.GetProperty("brokerMetrics").EnumerateArray());
        Assert.Equal(1, broker.GetProperty("brokerId").GetInt32());
        Assert.True(broker.GetProperty("bytesInPerSecond").GetDouble() > 0);
        Assert.Equal(0, broker.GetProperty("isrShrinks").GetDouble());
        Assert.Empty(result.StructuredContent!.Value.GetProperty("notCollected").EnumerateArray());
    }

    [Fact]
    public async Task Cluster_diagnostics_name_the_skewed_partition_from_broker_data()
    {
        await using var client = await StartAsync(withPrometheus: true);

        var result = await client.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);

        Assert.True(result.IsError != true, Text(result));
        var findings = result.StructuredContent!.Value.GetProperty("findings").EnumerateArray().ToList();
        var skew = Assert.Single(findings, f => f.GetProperty("ruleId").GetString() == "PartitionSizeSkew");
        Assert.Contains($"{BrokerMetricsFixture.SkewedTopic}[0]", skew.GetProperty("description").GetString());
        Assert.Empty(result.StructuredContent!.Value.GetProperty("evidenceGaps").EnumerateArray());
    }

    [Fact]
    public async Task Without_prometheus_broker_metrics_are_null_and_the_gap_says_why()
    {
        await using var client = await StartAsync(withPrometheus: false);

        var metrics = await client.CallToolAsync("get_cluster_metrics", new Dictionary<string, object?>(), cancellationToken: Ct);
        var diagnostics = await client.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);

        Assert.True(metrics.IsError != true, Text(metrics));
        Assert.Equal(System.Text.Json.JsonValueKind.Null, metrics.StructuredContent!.Value.GetProperty("brokerMetrics").ValueKind);
        Assert.Contains("not configured", Text(metrics));
        Assert.Contains("not configured", Text(diagnostics));
        Assert.DoesNotContain("PartitionSizeSkew", Text(diagnostics));
    }
}
