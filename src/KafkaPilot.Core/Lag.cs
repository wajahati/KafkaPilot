namespace KafkaPilot.Core;

/// <summary>Which end offset lag is measured against.</summary>
public enum EndOffsetBasis
{
    /// <summary>What a read_uncommitted consumer can reach.</summary>
    HighWatermark,
    /// <summary>What a read_committed consumer can reach.</summary>
    LastStableOffset,
}

/// <summary>Why a lag value is, or is not, available.</summary>
public enum LagStatus
{
    /// <summary>Committed offset is inside the log.</summary>
    Ok,
    /// <summary>The group never committed this partition.</summary>
    NoCommittedOffset,
    /// <summary>Retention removed records the group had not consumed.</summary>
    TruncatedByRetention,
    /// <summary>Committed offset is past the end offset.</summary>
    CommittedBeyondEnd,
    /// <summary>Log offsets could not be read.</summary>
    Unavailable,
}

/// <summary>Raw offsets of one partition; null means not known.</summary>
public sealed record PartitionOffsets(TopicPartitionId Id, long? Committed, long? LogStart, long? End);

/// <summary>Lag of one partition. Unknown lag is null, never zero.</summary>
/// <param name="Offsets">The offsets the values were derived from.</param>
/// <param name="Status">How to read <paramref name="Lag"/>.</param>
/// <param name="Lag">Offsets still readable and not consumed.</param>
/// <param name="LostToRetention">Offsets deleted before the group consumed them.</param>
public sealed record PartitionLag(PartitionOffsets Offsets, LagStatus Status, long? Lag, long LostToRetention = 0)
{
    /// <summary>Classifies raw offsets and computes lag.</summary>
    public static PartitionLag From(PartitionOffsets o) => o switch
    {
        { LogStart: null } or { End: null } => new(o, LagStatus.Unavailable, null),
        { Committed: null or < 0 } => new(o, LagStatus.NoCommittedOffset, null),
        _ when o.Committed > o.End => new(o, LagStatus.CommittedBeyondEnd, null),
        _ when o.Committed < o.LogStart => new(o, LagStatus.TruncatedByRetention, o.End - o.LogStart, o.LogStart.Value - o.Committed.Value),
        _ => new(o, LagStatus.Ok, o.End - o.Committed),
    };
}

/// <summary>Lag of a group at one moment.</summary>
public sealed record GroupLag(string GroupId, EndOffsetBasis Basis, IReadOnlyList<PartitionLag> Partitions, DateTimeOffset CapturedAt)
{
    /// <summary>Number of partitions with a known lag.</summary>
    public int KnownPartitions => Partitions.Count(p => p.Lag is not null);

    /// <summary>Sum over known partitions only; null when none is known.</summary>
    public long? TotalLag => KnownPartitions == 0 ? null : Partitions.Sum(p => p.Lag);
}
