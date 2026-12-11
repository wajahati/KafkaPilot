using System.Globalization;
using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>One durability concern about a topic.</summary>
public sealed record DurabilityFlag(string Check, Severity Severity, string Description, string Recommendation);

/// <summary>Replication and durability settings of a topic, with what is wrong with them.</summary>
public sealed record DurabilityAudit(
    string Topic,
    int Partitions,
    int ReplicationFactor,
    bool ReplicationFactorUniform,
    int? MinInsyncReplicas,
    bool? UncleanLeaderElection,
    long? RetentionMs,
    IReadOnlyList<DurabilityFlag> Flags,
    IReadOnlyList<string> NotChecked);

/// <summary>Audits a topic against common durability practice. Pure function.</summary>
public static class TopicDurability
{
    /// <summary>Checks replication factor, min.insync.replicas and unclean leader election.</summary>
    public static DurabilityAudit Audit(TopicDescription topic, IReadOnlyDictionary<string, string?> config)
    {
        var factors = topic.Partitions.Select(p => p.Replicas.Count).Distinct().ToList();
        var rf = factors.Count == 0 ? 0 : factors.Max();
        int? minIsr = config.TryGetValue("min.insync.replicas", out var m) && int.TryParse(m, CultureInfo.InvariantCulture, out var mi) ? mi : null;
        var unclean = config.TryGetValue("unclean.leader.election.enable", out var u) && bool.TryParse(u, out var b) ? b : (bool?)null;
        long? retention = config.TryGetValue("retention.ms", out var r) && long.TryParse(r, CultureInfo.InvariantCulture, out var ri) ? ri : null;
        var flags = new List<DurabilityFlag>();
        List<string> notChecked = [];

        if (rf == 1)
        {
            flags.Add(new("replication", Severity.Critical, "Replication factor is 1: losing the broker that holds a partition loses its data and takes it offline.", "Increase the replication factor to at least 3 (a partition reassignment)."));
        }
        else if (rf == 2)
        {
            flags.Add(new("replication", Severity.Warning, "Replication factor is 2: one broker failure leaves a single copy, and min.insync.replicas of 2 would then block writes.", "Use a replication factor of 3 with min.insync.replicas of 2."));
        }

        if (factors.Count > 1)
        {
            flags.Add(new("replication-uniform", Severity.Warning, $"Partitions have different replication factors ({string.Join(", ", factors.Order())}).", "Reassign partitions so that all use the same factor."));
        }

        if (minIsr is null)
        {
            notChecked.Add("min.insync.replicas could not be read, so write durability was not assessed.");
        }
        else if (rf >= 2 && minIsr < 2)
        {
            flags.Add(new("min-insync-replicas", Severity.Warning, $"min.insync.replicas is {minIsr}: a producer using acks=all can be acknowledged by the leader alone.", "Set min.insync.replicas to 2 for topics with a replication factor of 3."));
        }
        else if (rf >= 1 && minIsr >= rf && rf > 1)
        {
            flags.Add(new("min-insync-replicas", Severity.Warning, $"min.insync.replicas ({minIsr}) is not below the replication factor ({rf}): one broker down blocks every acks=all write.", "Keep min.insync.replicas below the replication factor so one broker can fail."));
        }

        if (unclean is true)
        {
            flags.Add(new("unclean-leader-election", Severity.Critical, "Unclean leader election is enabled: an out-of-sync replica can become leader and acknowledged records can be lost.", "Set unclean.leader.election.enable=false unless availability matters more than the data."));
        }
        else if (unclean is null)
        {
            notChecked.Add("unclean.leader.election.enable could not be read.");
        }

        notChecked.Add("Producer settings (acks, idempotence): not visible to Kafka metadata; durability also depends on them.");
        return new(topic.Name, topic.Partitions.Count, rf, factors.Count <= 1, minIsr, unclean, retention, flags, notChecked);
    }
}
