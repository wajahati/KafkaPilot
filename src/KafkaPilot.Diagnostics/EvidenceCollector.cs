using System.Globalization;
using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>
/// Gathers the evidence rules need. Kafka itself is required; history and application metrics are
/// optional, and their absence is recorded as a named gap rather than failing the run.
/// </summary>
public sealed class EvidenceCollector(
    IKafkaReader kafka,
    TimeProvider clock,
    TrendOptions trend,
    DiagnosticOptions diagnostics,
    string cluster,
    ILagHistoryStore? history = null,
    IConsumerMetricsSource? metrics = null,
    IBrokerMetricsSource? brokerMetrics = null)
{
    /// <summary>Evidence for one consumer group over the trailing window.</summary>
    public async Task<(DiagnosticContext Context, IReadOnlyList<string> Gaps)> CollectGroupAsync(
        string groupId, TimeSpan window, CancellationToken cancellationToken)
    {
        var gaps = new List<string>();
        var now = clock.GetUtcNow();
        var group = await kafka.DescribeConsumerGroupAsync(groupId, cancellationToken);
        var offsets = await kafka.GetGroupOffsetsAsync(groupId, EndOffsetBasis.HighWatermark, cancellationToken);
        var lag = new GroupLag(groupId, EndOffsetBasis.HighWatermark, [.. offsets.Select(PartitionLag.From)], now);
        var clusterInfo = await kafka.DescribeClusterAsync(cancellationToken);

        var topicNames = lag.Partitions.Select(p => p.Offsets.Id.Topic).ToHashSet(StringComparer.Ordinal);
        var allTopics = await kafka.ListTopicsAsync(cancellationToken);
        var topics = allTopics.Where(t => topicNames.Contains(t.Name)).ToList();

        var retention = new Dictionary<string, long?>();
        foreach (var topic in topicNames)
        {
            retention[topic] = await RetentionAsync(topic, gaps, cancellationToken);
        }

        if (group.State == GroupState.Unknown)
        {
            gaps.Add("Group state and members are unavailable (the group may use the new rebalance protocol), so membership rules cannot run.");
        }

        var groupTrend = await TrendAsync(groupId, window, now, gaps, cancellationToken);
        var appMetrics = await MetricsAsync(groupId, window, gaps, cancellationToken);

        var deadLetters = await DeadLettersAsync(topicNames, allTopics, window, now, gaps, cancellationToken);

        return (new(clusterInfo, topics, group, lag, groupTrend, appMetrics, window, retention, now, DeadLetters: deadLetters), gaps);
    }

    /// <summary>Evidence about one topic, or one partition of it.</summary>
    public async Task<(DiagnosticContext Context, IReadOnlyList<string> Gaps)> CollectTopicAsync(string topic, int? partition, CancellationToken cancellationToken)
    {
        var now = clock.GetUtcNow();
        var clusterInfo = await kafka.DescribeClusterAsync(cancellationToken);
        var found = (await kafka.ListTopicsAsync(cancellationToken)).FirstOrDefault(t => t.Name == topic)
            ?? throw new ResourceNotFoundException("Topic", topic);
        if (partition is { } p)
        {
            found = found with { Partitions = [.. found.Partitions.Where(x => x.Partition == p)] };
            if (found.Partitions.Count == 0)
            {
                throw new ResourceNotFoundException("Partition", $"{topic}[{p}]");
            }
        }

        var (brokers, sizes, gaps) = await BrokerEvidence.ReadAsync(brokerMetrics, clusterInfo.Brokers.Select(b => b.Id), diagnostics.BrokerMetricsWindow, cancellationToken);
        return (new(clusterInfo, [found], null, null, null, null, diagnostics.BrokerMetricsWindow, new Dictionary<string, long?>(), now, brokers, sizes), gaps);
    }

    /// <summary>Evidence about brokers and every topic.</summary>
    public async Task<(DiagnosticContext Context, IReadOnlyList<string> Gaps)> CollectClusterAsync(CancellationToken cancellationToken)
    {
        var now = clock.GetUtcNow();
        var clusterInfo = await kafka.DescribeClusterAsync(cancellationToken);
        var topics = await kafka.ListTopicsAsync(cancellationToken);
        var (brokers, sizes, gaps) = await BrokerEvidence.ReadAsync(brokerMetrics, clusterInfo.Brokers.Select(b => b.Id), diagnostics.BrokerMetricsWindow, cancellationToken);
        return (new(clusterInfo, topics, null, null, null, null, diagnostics.BrokerMetricsWindow, new Dictionary<string, long?>(), now, brokers, sizes), gaps);
    }

    // The dead-letter topic is found by name (source topic plus a suffix); Kafka records no link between the two.
    // Growth is the end offset minus the offset at the start of the window, so no record content is read.
    private async Task<IReadOnlyList<DeadLetterEvidence>?> DeadLettersAsync(
        IEnumerable<string> sources, IReadOnlyList<TopicDescription> all, TimeSpan window, DateTimeOffset now, List<string> gaps, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(diagnostics.DeadLetterSuffix))
        {
            gaps.Add("Dead-letter growth is turned off (no dead-letter suffix is configured), so it is not assessed.");
            return null;
        }

        var existing = all.Select(t => t.Name).ToHashSet(StringComparer.Ordinal);
        var candidates = sources.Order(StringComparer.Ordinal).Select(s => (Source: s, Dead: s + diagnostics.DeadLetterSuffix)).ToList();
        var found = new List<DeadLetterEvidence>();
        foreach (var (source, dead) in candidates.Where(c => existing.Contains(c.Dead)))
        {
            try
            {
                var offsets = await kafka.GetTopicOffsetsAsync(dead, EndOffsetBasis.HighWatermark, cancellationToken);
                var atStart = await kafka.GetOffsetsForTimestampAsync(dead, now - window, cancellationToken);
                long added = 0, retained = 0;
                var complete = offsets.Count > 0;
                foreach (var p in offsets)
                {
                    if (p.LogStart is not { } start || p.End is not { } end || !atStart.TryGetValue(p.Id.Partition, out var from))
                    {
                        complete = false;
                        break;
                    }

                    retained += end - start;
                    added += Math.Max(0, end - Math.Max(from, start));
                }

                if (complete)
                {
                    found.Add(new(dead, source, added, retained));
                }
                else
                {
                    gaps.Add($"Dead-letter topic '{dead}' could not be read completely (some partitions had no offsets), so its growth is not assessed.");
                }
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                gaps.Add($"Dead-letter topic '{dead}' could not be read ({e.GetType().Name}), so its growth is not assessed.");
            }
        }

        if (!candidates.Any(c => existing.Contains(c.Dead)))
        {
            gaps.Add($"No dead-letter topic exists for the topics this group reads (looked for {string.Join(", ", candidates.Take(5).Select(c => $"'{c.Dead}'"))}), so dead-letter growth is not assessed.");
        }

        return found;
    }

    private async Task<long?> RetentionAsync(string topic, List<string> gaps, CancellationToken cancellationToken)
    {
        try
        {
            var config = await kafka.GetTopicConfigAsync(topic, cancellationToken);
            return config.TryGetValue("retention.ms", out var value) && long.TryParse(value, CultureInfo.InvariantCulture, out var ms) && ms > 0 ? ms : null;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            gaps.Add($"Retention of topic '{topic}' could not be read ({e.GetType().Name}); retention risk is not assessed for it.");
            return null;
        }
    }

    private async Task<LagTrend?> TrendAsync(string groupId, TimeSpan window, DateTimeOffset now, List<string> gaps, CancellationToken cancellationToken)
    {
        if (history is null)
        {
            gaps.Add("Lag history is not configured (no database), so trends, rates and hot-partition traffic are unavailable.");
            return null;
        }

        try
        {
            var samples = await history.GetAsync(cluster, groupId, now - window, cancellationToken);
            if (samples.Count == 0)
            {
                gaps.Add("No lag history has been recorded for this group in the window.");
                return null;
            }

            var result = LagTrendAnalyzer.MarkStale(LagTrendAnalyzer.Analyze(samples, trend), samples[^1].CapturedAt, now, diagnostics.HistoryMaxAge);
            gaps.AddRange(result.Notes.Where(n => n.StartsWith("History is stale", StringComparison.Ordinal) || n.StartsWith("A trend needs", StringComparison.Ordinal)));
            return result;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            gaps.Add($"Lag history could not be read ({e.GetType().Name}).");
            return null;
        }
    }

    private async Task<ConsumerMetrics?> MetricsAsync(string groupId, TimeSpan window, List<string> gaps, CancellationToken cancellationToken)
    {
        if (metrics is null)
        {
            gaps.Add("Application metrics are not configured (no Prometheus), so processing latency, failures and rebalances are unavailable.");
            return null;
        }

        try
        {
            var result = await metrics.GetAsync(groupId, window, cancellationToken);
            if (result is null)
            {
                gaps.Add("The consumer application reported no metrics in the window; it may not be instrumented, or it has not run.");
            }

            return result;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            gaps.Add($"Application metrics could not be read ({e.GetType().Name}).");
            return null;
        }
    }
}
