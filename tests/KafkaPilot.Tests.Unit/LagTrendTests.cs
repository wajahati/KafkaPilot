using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class LagTrendTests
{
    private static readonly TrendOptions Options = new();

    /// <summary>Snapshots 20 s apart, one partition, offsets given per sample.</summary>
    private static List<GroupLag> History(params (long? Committed, long End)[] samples) =>
        [.. samples.Select((s, i) => new GroupLag("g", EndOffsetBasis.HighWatermark,
            [PartitionLag.From(new(new("t", 0), s.Committed, 0, s.End))], DateTimeOffset.UnixEpoch.AddSeconds(20 * i)))];

    [Fact]
    public void Growing_lag_has_rates_slope_and_no_drain_estimate()
    {
        // +100 appended and +40 consumed every 20 s
        var trend = LagTrendAnalyzer.Analyze(History((0, 100), (40, 200), (80, 300), (120, 400), (160, 500)), Options);

        Assert.Equal(TrendDirection.Growing, trend.Direction);
        Assert.Equal((5.0, 2.0, 3.0), (trend.IngressPerSecond, trend.ConsumedPerSecond, trend.LagGrowthPerSecond));
        Assert.Equal(220, trend.MovingAverageLag);
        Assert.Null(trend.EstimatedDrainTime);
    }

    [Fact]
    public void Shrinking_lag_estimates_drain_from_net_rate()
    {
        // backlog 500, consuming 100 per 20 s with 20 appended
        var trend = LagTrendAnalyzer.Analyze(History((0, 500), (100, 520), (200, 540), (300, 560), (400, 580)), Options);

        Assert.Equal(TrendDirection.Shrinking, trend.Direction);
        Assert.Equal(TimeSpan.FromSeconds(45), trend.EstimatedDrainTime); // 180 / (5 - 1)
    }

    [Fact]
    public void Too_little_history_is_not_a_trend() =>
        Assert.Equal(TrendDirection.InsufficientData,
            LagTrendAnalyzer.Analyze(History((0, 100), (0, 200)), Options).Direction);

    [Fact]
    public void Empty_history_is_not_a_trend() =>
        Assert.Equal(TrendDirection.InsufficientData, LagTrendAnalyzer.Analyze([], Options).Direction);

    [Fact]
    public void Samples_before_an_offset_reset_are_ignored()
    {
        var trend = LagTrendAnalyzer.Analyze(
            History((900, 1000), (0, 1000), (0, 1000), (0, 1000), (0, 1000), (0, 1000)), Options);

        Assert.Equal((TrendDirection.Stable, 5), (trend.Direction, trend.Samples));
        Assert.Contains(trend.Notes, n => n.Contains("backwards"));
    }

    [Fact]
    public void Never_committed_partitions_are_not_read_as_zero() =>
        Assert.Null(LagTrendAnalyzer.Analyze(
            History((null, 1), (null, 2), (null, 3), (null, 4), (null, 5)), Options).LagGrowthPerSecond);

    [Fact]
    public void Old_history_is_flagged_and_loses_its_direction()
    {
        var history = History((0, 100), (40, 200), (80, 300), (120, 400), (160, 500));
        var trend = LagTrendAnalyzer.Analyze(history, Options);
        var newest = history[^1].CapturedAt;

        var stale = LagTrendAnalyzer.MarkStale(trend, newest, newest.AddMinutes(5), TimeSpan.FromMinutes(1));

        Assert.Equal(TrendDirection.InsufficientData, stale.Direction);
        Assert.Contains(stale.Notes, n => n.Contains("stale"));
        Assert.Same(trend, LagTrendAnalyzer.MarkStale(trend, newest, newest.AddSeconds(10), TimeSpan.FromMinutes(1)));
    }
}
