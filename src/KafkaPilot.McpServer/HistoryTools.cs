using System.ComponentModel;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Tools over persisted history. <paramref name="history"/> is null when no database is configured.</summary>
[McpServerToolType]
public sealed class HistoryTools(KafkaClusterOptions cluster, TrendOptions trend, HistoryOptions collection, TimeProvider clock, ILagHistoryStore? history = null)
{
    private const int MaxPoints = 200;

    [McpServerTool(Name = "get_consumer_lag_history", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Recorded total lag over time, with growth rate, ingress and consumption rates and drain estimate.")]
    public async Task<LagHistoryReport> GetConsumerLagHistory(
        [Description("Consumer group id.")] string groupId,
        [Description("How far back to look, 1 to 10080 minutes.")] int minutes = 60,
        CancellationToken cancellationToken = default)
    {
        KafkaTools.ValidateGroup(groupId);
        if (minutes is < 1 or > 10080)
        {
            throw new McpException("minutes must be between 1 and 10080.");
        }

        if (history is null)
        {
            throw new McpException("Lag history is not configured: set KafkaPilot__Database__ConnectionString and run KafkaPilot.Api to collect it.");
        }

        var samples = await history.GetAsync(cluster.Name, groupId, clock.GetUtcNow().AddMinutes(-minutes), cancellationToken);

        // Thin evenly for the response; the trend uses every sample.
        var step = Math.Max(1, (int)Math.Ceiling(samples.Count / (double)MaxPoints));
        var points = samples.Where((_, i) => (samples.Count - 1 - i) % step == 0)
            .Select(s => new LagPoint(s.CapturedAt, s.TotalLag, s.KnownPartitions, s.Partitions.Count))
            .ToList();

        var maxAge = TimeSpan.FromSeconds(Math.Max(60, 3 * collection.Interval.TotalSeconds));
        return new(groupId, minutes, samples.Count, points,
            LagTrendAnalyzer.MarkStale(LagTrendAnalyzer.Analyze(samples, trend), samples.Count == 0 ? null : samples[^1].CapturedAt, clock.GetUtcNow(), maxAge));
    }
}

/// <summary>Total lag at one moment.</summary>
public sealed record LagPoint(DateTimeOffset CapturedAt, long? TotalLag, int KnownPartitions, int Partitions);

/// <summary>History window of a group.</summary>
public sealed record LagHistoryReport(string GroupId, int Minutes, int Samples, IReadOnlyList<LagPoint> Points, LagTrend Trend);
