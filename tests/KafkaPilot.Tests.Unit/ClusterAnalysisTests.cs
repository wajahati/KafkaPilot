using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class ClusterAnalysisTests
{
    private static ClusterDescription Cluster(params int[] ids) => new("c", ids[0], [.. ids.Select(i => new BrokerInfo(i, $"b{i}", 9092, null))]);

    private static PartitionDescription P(int partition, int? leader, int[] replicas, int[]? isr = null) => new(partition, leader, replicas, isr ?? replicas);

    private static TopicDescription Topic(string name, params PartitionDescription[] partitions) => new(name, name.StartsWith("__"), partitions);

    [Fact]
    public void Evenly_spread_leaders_are_balanced()
    {
        var topic = Topic("t", P(0, 1, [1, 2]), P(1, 2, [2, 3]), P(2, 3, [3, 1]));

        var result = ClusterAnalysis.Distribute(Cluster(1, 2, 3), [topic]);

        Assert.Equal((0, 0, true, 0), (result.LeaderSkew, result.ReplicaSkew, result.Balanced, result.NonPreferredLeaders));
    }

    [Fact]
    public void Skew_of_one_is_as_balanced_as_the_numbers_allow()
    {
        // 4 partitions over 3 brokers cannot be better than 2/1/1.
        var topic = Topic("t", P(0, 1, [1]), P(1, 2, [2]), P(2, 3, [3]), P(3, 1, [1]));

        Assert.True(ClusterAnalysis.Distribute(Cluster(1, 2, 3), [topic]).Balanced);
    }

    [Fact]
    public void One_broker_leading_everything_is_imbalanced_and_idle_brokers_count_as_zero()
    {
        var topic = Topic("t", P(0, 1, [1, 2]), P(1, 1, [1, 2]), P(2, 1, [1, 2]), P(3, 1, [1, 2]));

        var result = ClusterAnalysis.Distribute(Cluster(1, 2, 3), [topic]);

        Assert.False(result.Balanced);
        Assert.Equal(4, result.LeaderSkew);
        Assert.Equal(0, result.Brokers.Single(b => b.BrokerId == 3).Replicas);
    }

    [Fact]
    public void Leaders_that_are_not_the_preferred_replica_are_counted()
    {
        var topic = Topic("t", P(0, 2, [1, 2]), P(1, 1, [1, 2]));

        Assert.Equal(1, ClusterAnalysis.Distribute(Cluster(1, 2), [topic]).NonPreferredLeaders);
    }

    [Fact]
    public void A_broker_that_only_appears_in_replica_lists_is_marked_outside_membership()
    {
        var topic = Topic("t", P(0, 1, [1, 3], [1]));

        var broker3 = ClusterAnalysis.Distribute(Cluster(1, 2), [topic]).Brokers.Single(b => b.BrokerId == 3);

        Assert.Equal((false, 1, 0), (broker3.InMembership, broker3.Replicas, broker3.InSyncReplicas));
    }

    [Fact]
    public void Statistics_count_internal_topics_apart_and_group_by_replication_factor()
    {
        var stats = ClusterAnalysis.Statistics(Cluster(1, 2, 3),
            [Topic("a", P(0, 1, [1, 2, 3]), P(1, 2, [2, 3, 1], [2])), Topic("b", P(0, null, [1], [])), Topic("__internal", P(0, 1, [1, 2, 3]))]);

        Assert.Equal((3, 2, 1, 4, 10), (stats.Brokers, stats.Topics, stats.InternalTopics, stats.Partitions, stats.Replicas));
        Assert.Equal(new Dictionary<int, int> { [1] = 1, [3] = 3 }, stats.PartitionsByReplicationFactor);
        // the offline partition has no replica in sync, so it is also under-replicated
        Assert.Equal((2, 1), (stats.UnderReplicatedPartitions, stats.OfflinePartitions));
        Assert.NotEmpty(stats.NotCollected);
    }
}

public class TopicDurabilityTests
{
    private static TopicDescription Topic(int rf, int partitions = 3) =>
        new("t", false, [.. Enumerable.Range(0, partitions).Select(i => new PartitionDescription(i, 1, [.. Enumerable.Range(1, rf)], [.. Enumerable.Range(1, rf)]))]);

    private static Dictionary<string, string?> Config(string? minIsr = "2", string? unclean = "false") =>
        new() { ["min.insync.replicas"] = minIsr, ["unclean.leader.election.enable"] = unclean, ["retention.ms"] = "604800000" };

    [Fact]
    public void Recommended_settings_raise_no_flags_but_still_say_producers_were_not_checked()
    {
        var audit = TopicDurability.Audit(Topic(3), Config());

        Assert.Empty(audit.Flags);
        Assert.Equal((3, 2, false, 604800000L), (audit.ReplicationFactor, audit.MinInsyncReplicas, audit.UncleanLeaderElection, audit.RetentionMs));
        Assert.Contains(audit.NotChecked, n => n.Contains("Producer settings"));
    }

    [Theory]
    [InlineData(1, "1", Severity.Critical, "replication")]
    [InlineData(2, "1", Severity.Warning, "replication")]
    [InlineData(3, "1", Severity.Warning, "min-insync-replicas")]
    [InlineData(3, "3", Severity.Warning, "min-insync-replicas")]
    public void Weak_settings_are_flagged(int rf, string minIsr, Severity severity, string check) =>
        Assert.Contains(TopicDurability.Audit(Topic(rf), Config(minIsr)).Flags, f => (f.Check, f.Severity) == (check, severity));

    [Fact]
    public void Unclean_leader_election_is_critical() =>
        Assert.Contains(TopicDurability.Audit(Topic(3), Config(unclean: "true")).Flags, f => f.Check == "unclean-leader-election" && f.Severity == Severity.Critical);

    [Fact]
    public void Mixed_replication_factors_are_flagged_and_the_highest_is_reported()
    {
        var topic = new TopicDescription("t", false, [new(0, 1, [1, 2, 3], [1, 2, 3]), new(1, 1, [1, 2], [1, 2])]);

        var audit = TopicDurability.Audit(topic, Config());

        Assert.False(audit.ReplicationFactorUniform);
        Assert.Equal(3, audit.ReplicationFactor);
        Assert.Contains(audit.Flags, f => f.Check == "replication-uniform");
    }

    [Fact]
    public void Unreadable_settings_are_listed_as_not_checked_and_not_assumed_safe()
    {
        var audit = TopicDurability.Audit(Topic(3), new Dictionary<string, string?>());

        Assert.Null(audit.MinInsyncReplicas);
        Assert.Contains(audit.NotChecked, n => n.Contains("min.insync.replicas"));
        Assert.Contains(audit.NotChecked, n => n.Contains("unclean.leader.election"));
    }
}
