using System.ComponentModel;
using KafkaPilot.Core;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Application metrics. <paramref name="metrics"/> is null when no Prometheus is configured.</summary>
[McpServerToolType]
public sealed class PerformanceTools(TimeProvider clock, IConsumerMetricsSource? metrics = null)
{
    [McpServerTool(Name = "analyze_consumer_performance", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Throughput, failures, retries, p95 processing and dependency latency and rebalances reported by the consumer application itself.")]
    public async Task<PerformanceReport> AnalyzeConsumerPerformance(
        [Description("Consumer group id.")] string groupId,
        [Description("Trailing window, 1 to 1440 minutes.")] int minutes = 5,
        CancellationToken cancellationToken = default)
    {
        KafkaTools.ValidateGroup(groupId);
        if (minutes is < 1 or > 1440)
        {
            throw new McpException("minutes must be between 1 and 1440.");
        }

        if (metrics is null)
        {
            throw new McpException("Application metrics are not configured: set KafkaPilot__Prometheus__Url.");
        }

        var values = await metrics.GetAsync(groupId, TimeSpan.FromMinutes(minutes), cancellationToken);
        return new(groupId, minutes, values, values is null
            ? "No metrics for this group: its application is not instrumented or has not reported in the window. This is not evidence of zero activity."
            : "Null fields were not reported by the application.", clock.GetUtcNow());
    }
}

/// <summary>What the application reported.</summary>
public sealed record PerformanceReport(string GroupId, int Minutes, ConsumerMetrics? Metrics, string Note, DateTimeOffset CapturedAt);
