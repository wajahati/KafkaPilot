using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>When a trend may be called, and what counts as flat.</summary>
public sealed class TrendOptions
{
    /// <summary>Fewest snapshots for a trend.</summary>
    public int MinSamples { get; set; } = 5;

    /// <summary>Shortest time covered for a trend.</summary>
    public TimeSpan MinSpan { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Lag changing slower than this (offsets per second) is Stable.</summary>
    public double StableRate { get; set; } = 0.5;

    /// <summary>Samples in the moving average.</summary>
    public int MovingAverageSamples { get; set; } = 5;
}

/// <summary>Direction of total lag.</summary>
public enum TrendDirection
{
    /// <summary>Not enough usable history.</summary>
    InsufficientData,
    /// <summary>Lag is rising.</summary>
    Growing,
    /// <summary>Lag is flat.</summary>
    Stable,
    /// <summary>Lag is falling.</summary>
    Shrinking,
}

/// <summary>Rates of one partition, in offsets per second.</summary>
public sealed record PartitionRate(TopicPartitionId Id, double IngressPerSecond, double ConsumedPerSecond);

/// <summary>Trend over the usable part of a history window.</summary>
/// <param name="Direction">Sign of the lag slope.</param>
/// <param name="Samples">Snapshots used.</param>
/// <param name="Span">Time they cover.</param>
/// <param name="LagGrowthPerSecond">Least-squares slope of total lag.</param>
/// <param name="MovingAverageLag">Mean total lag of the latest samples.</param>
/// <param name="IngressPerSecond">Offsets appended.</param>
/// <param name="ConsumedPerSecond">Offsets committed.</param>
/// <param name="EstimatedDrainTime">Only when consumption exceeds ingress and lag remains.</param>
/// <param name="Partitions">Per-partition rates.</param>
/// <param name="Notes">What was left out and why.</param>
public sealed record LagTrend(
    TrendDirection Direction,
    int Samples,
    TimeSpan Span,
    double? LagGrowthPerSecond,
    double? MovingAverageLag,
    double? IngressPerSecond,
    double? ConsumedPerSecond,
    TimeSpan? EstimatedDrainTime,
    IReadOnlyList<PartitionRate> Partitions,
    IReadOnlyList<string> Notes);

/// <summary>Derives rates and direction from persisted snapshots.</summary>
public static class LagTrendAnalyzer
{
    /// <summary>
    /// Uses the snapshots after the last backwards offset movement, and only partitions with
    /// known offsets in all of them, so every sample compares like with like.
    /// </summary>
    public static LagTrend Analyze(IReadOnlyList<GroupLag> history, TrendOptions options)
    {
        var notes = new List<string>();
        var samples = history.Count == 0
            ? []
            : history.Where(s => s.Basis == history[^1].Basis).OrderBy(s => s.CapturedAt).ToList();

        var start = 0;
        for (var i = 1; i < samples.Count; i++)
        {
            if (MovedBackwards(samples[i - 1], samples[i]))
            {
                start = i;
            }
        }

        if (start > 0)
        {
            notes.Add($"Offsets moved backwards (reset or recreated topic); history before {samples[start].CapturedAt:u} was ignored.");
            samples = samples[start..];
        }

        var span = samples.Count < 2 ? TimeSpan.Zero : samples[^1].CapturedAt - samples[0].CapturedAt;
        var usable = samples.Count == 0
            ? []
            : samples.Select(Known).Aggregate((a, b) => a.Keys.Where(b.ContainsKey).ToDictionary(k => k, k => a[k]))
                .Keys.OrderBy(k => k.Topic, StringComparer.Ordinal).ThenBy(k => k.Partition).ToList();

        if (samples.Count < options.MinSamples || span < options.MinSpan || usable.Count == 0)
        {
            notes.Add($"A trend needs at least {options.MinSamples} snapshots over {options.MinSpan.TotalSeconds:0} s with known offsets.");
            return new(TrendDirection.InsufficientData, samples.Count, span, null, null, null, null, null, [], notes);
        }

        var seen = samples[^1].Partitions.Count;
        if (usable.Count < seen)
        {
            notes.Add($"{seen - usable.Count} of {seen} partitions lack complete offsets and are excluded.");
        }

        var first = Known(samples[0]);
        var last = Known(samples[^1]);
        var seconds = span.TotalSeconds;
        var rates = usable.Select(id => new PartitionRate(
            id,
            (last[id].Offsets.End!.Value - first[id].Offsets.End!.Value) / seconds,
            (last[id].Offsets.Committed!.Value - first[id].Offsets.Committed!.Value) / seconds)).ToList();

        var points = samples.Select(s =>
        {
            var known = Known(s);
            return (X: (s.CapturedAt - samples[0].CapturedAt).TotalSeconds, Y: (double)usable.Sum(id => known[id].Lag!.Value));
        }).ToList();
        var meanX = points.Average(p => p.X);
        var meanY = points.Average(p => p.Y);
        var slope = points.Sum(p => (p.X - meanX) * (p.Y - meanY)) / points.Sum(p => (p.X - meanX) * (p.X - meanX));

        var ingress = rates.Sum(r => r.IngressPerSecond);
        var consumed = rates.Sum(r => r.ConsumedPerSecond);
        var current = points[^1].Y;
        var direction = slope > options.StableRate ? TrendDirection.Growing
            : slope < -options.StableRate ? TrendDirection.Shrinking
            : TrendDirection.Stable;

        notes.Add("Consumption is measured from commits, so it moves in steps of the commit interval.");

        return new(
            direction,
            samples.Count,
            span,
            slope,
            points.TakeLast(options.MovingAverageSamples).Average(p => p.Y),
            ingress,
            consumed,
            current > 0 && consumed > ingress ? TimeSpan.FromSeconds(current / (consumed - ingress)) : null,
            rates,
            notes);
    }

    /// <summary>A trend of old samples says nothing about now, so its direction is withdrawn.</summary>
    public static LagTrend MarkStale(LagTrend trend, DateTimeOffset? newestSample, DateTimeOffset now, TimeSpan maxAge) =>
        newestSample is { } newest && now - newest > maxAge
            ? trend with
            {
                Direction = TrendDirection.InsufficientData,
                EstimatedDrainTime = null,
                Notes = [.. trend.Notes, $"History is stale: the newest sample is from {newest:u}. Check the collector; rates above describe that earlier period."],
            }
            : trend;

    // Partitions with both offsets and a lag.
    private static Dictionary<TopicPartitionId, PartitionLag> Known(GroupLag sample) =>
        sample.Partitions.Where(p => p.Lag is not null).ToDictionary(p => p.Offsets.Id);

    private static bool MovedBackwards(GroupLag previous, GroupLag next)
    {
        var before = previous.Partitions.ToDictionary(p => p.Offsets.Id, p => p.Offsets);
        return next.Partitions.Any(p => before.TryGetValue(p.Offsets.Id, out var old)
            && (p.Offsets.End < old.End || p.Offsets.Committed < old.Committed));
    }
}
