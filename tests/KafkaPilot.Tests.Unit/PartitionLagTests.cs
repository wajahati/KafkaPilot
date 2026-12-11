using KafkaPilot.Core;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class PartitionLagTests
{
    private static readonly TopicPartitionId Id = new("orders", 0);

    [Theory]
    [InlineData(40L, 10L, 100L, LagStatus.Ok, 60L, 0L)]
    [InlineData(100L, 10L, 100L, LagStatus.Ok, 0L, 0L)]
    [InlineData(null, 10L, 100L, LagStatus.NoCommittedOffset, null, 0L)]
    [InlineData(-1001L, 10L, 100L, LagStatus.NoCommittedOffset, null, 0L)]
    [InlineData(4L, 10L, 100L, LagStatus.TruncatedByRetention, 90L, 6L)]
    [InlineData(101L, 10L, 100L, LagStatus.CommittedBeyondEnd, null, 0L)]
    [InlineData(40L, null, 100L, LagStatus.Unavailable, null, 0L)]
    [InlineData(40L, 10L, null, LagStatus.Unavailable, null, 0L)]
    public void Classifies_offsets(long? committed, long? logStart, long? end, LagStatus status, long? lag, long lost)
    {
        var result = PartitionLag.From(new(Id, committed, logStart, end));

        Assert.Equal((status, lag, lost), (result.Status, result.Lag, result.LostToRetention));
    }

    [Fact]
    public void Total_ignores_unknown_partitions_and_is_null_when_none_known()
    {
        var known = PartitionLag.From(new(Id, 40, 0, 100));
        var unknown = PartitionLag.From(new(Id with { Partition = 1 }, null, 0, 100));
        GroupLag Group(params PartitionLag[] p) => new("g", EndOffsetBasis.HighWatermark, p, DateTimeOffset.UnixEpoch);

        Assert.Equal((60L, 1), (Group(known, unknown).TotalLag, Group(known, unknown).KnownPartitions));
        Assert.Null(Group(unknown).TotalLag);
    }
}
