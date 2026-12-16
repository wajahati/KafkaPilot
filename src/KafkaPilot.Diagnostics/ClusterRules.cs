using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

internal sealed class PartitionOffline : RuleBase
{
    public override string Id => "PartitionOffline";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        var offline = c.Topics.SelectMany(t => t.Partitions.Where(p => p.IsOffline).Select(p => new TopicPartitionId(t.Name, p.Partition))).ToList();
        if (offline.Count == 0)
        {
            yield break;
        }

        yield return Finding(c, Severity.Critical, FindingKind.ConfirmedObservation,
            $"{offline.Count} partition(s) have no leader and cannot be read or written.",
            Capped(offline.Select(Tp)).Select(name => Kafka(c, "offline partition", name)),
            "The broker metadata lists no leader for these partitions.",
            ["Broker logs and controller state: why no replica could become leader."],
            ["Check which brokers hold the replicas (describe_topic) and bring them back.",
             "Only enable unclean leader election as a last resort; it can lose data."],
            ["describe_topic shows a leader for every partition.", "get_cluster_health reports no offline partitions."]);
    }
}

internal sealed class UnderReplicatedPartitions : RuleBase
{
    public override string Id => "UnderReplicatedPartitions";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        var under = c.Topics.SelectMany(t => t.Partitions.Where(p => p.IsUnderReplicated).Select(p => (Id: new TopicPartitionId(t.Name, p.Partition), Part: p))).ToList();
        if (under.Count == 0)
        {
            yield break;
        }

        var evidence = Capped(under.Select(u => $"{Tp(u.Id)} in sync {u.Part.InSyncReplicas.Count} of {u.Part.Replicas.Count}"))
            .Select(text => Kafka(c, "under-replicated partition", text)).ToList();
        var missingBrokers = c.Cluster is null ? [] : under.SelectMany(u => u.Part.Replicas).Distinct().Except(c.Cluster.Brokers.Select(b => b.Id)).Order().ToList();
        if (missingBrokers.Count > 0)
        {
            evidence.Add(Kafka(c, "brokers holding replicas but not in the cluster", string.Join(", ", missingBrokers)));
        }

        // Broker counters, when read, say whether replicas are being lost now (shrinks without expands) or recovering.
        evidence.AddRange((c.Brokers ?? []).Where(b => b.IsrShrinks is not null).OrderBy(b => b.BrokerId).Select(b => Broker(c,
            $"broker {b.BrokerId} ISR shrinks and expands in the window",
            $"{N(Math.Round(b.IsrShrinks!.Value))} shrinks, {(b.IsrExpands is { } e ? N(Math.Round(e)) : "unknown")} expands")));
        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"{under.Count} partition(s) have fewer in-sync replicas than assigned.",
            evidence,
            "Observed in broker metadata. A broker that is down, slow or catching up after a restart all look the same here. The broker counters, when listed, are kept by leaders: a stopped broker does not appear as a shrink, and its return appears as expands.",
            c.Brokers is null
                ? ["Change history of the in-sync replicas (shrink and expand counts): broker metrics are not available."]
                : ["Which partitions shrank, and why: broker logs. Broker counters are not per partition."],
            ["Check whether the missing brokers are running and whether they are catching up.",
             "With min.insync.replicas equal to the in-sync count, producers using acks=all will start to fail."],
            ["get_cluster_health reports no under-replicated partitions."]);
    }
}

internal sealed class ReplayRetentionRisk(DiagnosticOptions options) : RuleBase
{
    public override string Id => "ReplayRetentionRisk";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.Lag is not { } lag)
        {
            yield break;
        }

        var truncated = lag.Partitions.Where(p => p.Status == LagStatus.TruncatedByRetention).ToList();
        if (truncated.Count > 0)
        {
            yield return Finding(c, Severity.Critical, FindingKind.ConfirmedObservation,
                $"{truncated.Sum(p => p.LostToRetention)} offsets were deleted by retention before the group consumed them.",
                Capped(truncated.Select(p => $"{Tp(p.Offsets.Id)}: committed {p.Offsets.Committed} is below log start {p.Offsets.LogStart}"))
                    .Select(text => Kafka(c, "data loss", text)),
                "The committed offset is older than the oldest record the broker still has, so those records are gone.",
                ["Whether the lost records matter (that depends on the application)."],
                ["Recover the data from another source if it matters, then decide where the group should resume.",
                 "Raise retention or consume faster so it does not recur."],
                ["No partition reports TruncatedByRetention."]);
        }

        if (c.Trend is not { IngressPerSecond: > 0 } trend)
        {
            yield break;
        }

        foreach (var topic in lag.Partitions.Where(p => p.Lag is not null && p.Status == LagStatus.Ok).GroupBy(p => p.Offsets.Id.Topic))
        {
            var ingress = trend.Partitions.Where(r => r.Id.Topic == topic.Key).Sum(r => r.IngressPerSecond);
            var backlog = topic.Sum(p => p.Lag!.Value);
            if (ingress <= 0 || backlog <= 0 || !c.TopicRetentionMs.TryGetValue(topic.Key, out var retentionMs) || retentionMs is not > 0)
            {
                continue;
            }

            var oldestUnread = TimeSpan.FromSeconds(backlog / ingress);
            var retention = TimeSpan.FromMilliseconds(retentionMs.Value);
            if (oldestUnread < retention * options.RetentionRiskFraction)
            {
                continue;
            }

            yield return Finding(c, Severity.Warning, FindingKind.InferredExplanation,
                $"Unread records in '{topic.Key}' may soon be deleted by retention.",
                [Kafka(c, "retention.ms", $"{retentionMs} ({N(retention.TotalHours)} h)"),
                 Kafka(c, "backlog", backlog.ToString()),
                 History(c, "ingress", Rate(ingress)),
                 History(c, "estimated age of oldest unread record", $"{N(oldestUnread.TotalHours)} h")],
                "Inference: backlog divided by the incoming rate approximates how old the oldest unread record is, assuming a steady rate. It is within the configured share of retention.",
                ["The real timestamp of the oldest unread record (get_message_metadata reads one record's timestamp, for topics on the message allow-list)."],
                ["Speed up consumption, or raise retention.ms for the topic, before the oldest unread records expire."],
                ["The estimated age of the oldest unread record falls well below retention."]);
        }
    }
}

internal sealed class IsrChurn(DiagnosticOptions options) : RuleBase
{
    public override string Id => "IsrChurn";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        // increase() extrapolates, so 3 real events can read 2.97.
        var churning = (c.Brokers ?? []).Where(b => b.IsrShrinks is { } shrinks && Math.Round(shrinks) >= options.IsrShrinkThreshold).OrderBy(b => b.BrokerId).ToList();
        if (churning.Count == 0)
        {
            yield break;
        }

        var window = c.MetricsWindow.TotalMinutes;
        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"Leaders on {churning.Count} broker(s) repeatedly dropped followers from the in-sync set in the last {N(window)} minutes.",
            churning.Select(b => Broker(c, $"broker {b.BrokerId} ISR shrinks and expands in the window", $"{N(Math.Round(b.IsrShrinks!.Value))} shrinks, {(b.IsrExpands is { } e ? N(Math.Round(e)) : "unknown")} expands")),
            "Counted by the leader broker. Every shrink is a leader dropping a follower that stopped fetching or fell behind for replica.lag.time.max.ms; every expand is one rejoining. A broker that was stopped or restarted is removed by the controller instead and is not counted as a shrink. The counters do not say which partitions or why.",
            ["Which partitions were affected and the cause: broker logs, network, disk and garbage collection pauses. Per-partition ISR changes are not collected."],
            ["Read the logs of the named brokers around the shrinks.",
             "Check disk latency, network between brokers and long garbage collection pauses on the followers.",
             "If it persists, compare replica.lag.time.max.ms with the actual follower fetch lag."],
            ["get_cluster_metrics shows the shrink count no longer growing.", "get_cluster_health reports no under-replicated partitions."]);
    }
}

internal sealed class PartitionSizeSkew(DiagnosticOptions options) : RuleBase
{
    public override string Id => "PartitionSizeSkew";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.PartitionSizes is not { Count: > 0 } sizes)
        {
            yield break;
        }

        foreach (var topic in c.Topics.Where(t => !t.IsInternal).OrderBy(t => t.Name, StringComparer.Ordinal))
        {
            // Partitions the brokers did not report are left out: unknown is not empty.
            var parts = sizes.Where(s => s.Id.Topic == topic.Name).OrderBy(s => s.Bytes).ToList();
            if (parts.Count < 3)
            {
                continue;
            }

            var median = parts.Count % 2 == 1 ? parts[parts.Count / 2].Bytes : (parts[parts.Count / 2 - 1].Bytes + parts[parts.Count / 2].Bytes) / 2.0;
            var biggest = parts[^1];
            if (biggest.Bytes < options.MinPartitionSizeBytes || biggest.Bytes < median * options.PartitionSizeRatio)
            {
                continue;
            }

            yield return Finding(c, Severity.Info, FindingKind.ConfirmedObservation,
                $"Partition {Tp(biggest.Id)} holds {N(biggest.Bytes / 1048576.0)} MiB, much more than the median partition of its topic.",
                [Broker(c, "largest partition", $"{Tp(biggest.Id)}: {biggest.Bytes} bytes"),
                 Broker(c, "median partition of the topic", $"{N(median)} bytes over {parts.Count} reporting partitions")],
                "Measured on disk by the brokers. Size is what accumulated within retention, not today's traffic. Uneven keys explain it, but so do log compaction, different segment timing and a partition that was catching up.",
                ["Whether the skew is current: lag history shows each partition's ingress (PartitionLagImbalance) when a consumer group reads this topic.",
                 "Which key dominates: message tools can sample the largest partition."],
                ["Check the producer's partitioning key, and whether one key carries most of the traffic.",
                 "Consider a better-distributed key or more partitions before the hot partition limits throughput."],
                ["get_partition_details on the partition and its siblings shows similar offsets after the change."]);
        }
    }
}
