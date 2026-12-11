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

        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"{under.Count} partition(s) have fewer in-sync replicas than assigned.",
            evidence,
            "Observed in broker metadata. A broker that is down, slow or catching up after a restart all look the same here.",
            ["Change history of the in-sync replicas (shrink and expand rates) needs broker metrics, which are not collected yet."],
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
                ["The real timestamp of the oldest unread record (message inspection is not available yet)."],
                ["Speed up consumption, or raise retention.ms for the topic, before the oldest unread records expire."],
                ["The estimated age of the oldest unread record falls well below retention."]);
        }
    }
}
