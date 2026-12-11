using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>Current lag of a group, with the caveats needed to read it correctly.</summary>
public sealed record LagReport(
    GroupState State,
    int Members,
    long? TotalLag,
    int KnownPartitions,
    GroupLag Lag,
    IReadOnlyList<string> Notes);

/// <summary>Turns offsets into a point-in-time lag report.</summary>
public static class LagAnalyzer
{
    /// <summary>Computes lag and explains every gap in it. Trends need history and are not part of this.</summary>
    public static LagReport Analyze(ConsumerGroup group, IReadOnlyList<PartitionOffsets> offsets, EndOffsetBasis basis, DateTimeOffset capturedAt)
    {
        var lag = new GroupLag(group.GroupId, basis, [.. offsets.Select(PartitionLag.From)], capturedAt);
        var notes = new List<string>
        {
            "Single snapshot: it cannot show whether lag is growing or shrinking.",
            "Lag is an offset difference; on compacted or transactional topics it can exceed the record count.",
        };

        if (group.State == GroupState.Unknown)
        {
            notes.Add("The group's state and members are unavailable (it may use the new rebalance protocol); lag below is still read from committed offsets.");
        }
        else if (group.Members.Count == 0)
        {
            notes.Add("The group has no active members, so nothing is consuming.");
        }

        Note(LagStatus.NoCommittedOffset, "have no committed offset; their lag is unknown and excluded from the total");
        Note(LagStatus.Unavailable, "could not be read; their lag is unknown and excluded from the total");
        Note(LagStatus.CommittedBeyondEnd, "have a committed offset past the end offset (recreated or truncated topic, or a moving log); excluded from the total");
        Note(LagStatus.TruncatedByRetention, $"lost {lag.Partitions.Sum(p => p.LostToRetention)} offsets to retention before they were consumed");

        return new(group.State, group.Members.Count, lag.TotalLag, lag.KnownPartitions, lag, notes);

        void Note(LagStatus status, string text)
        {
            var count = lag.Partitions.Count(p => p.Status == status);
            if (count > 0)
            {
                notes.Add($"{count} partition(s) {text}.");
            }
        }
    }
}
