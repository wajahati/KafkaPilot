using System.Buffers.Binary;
using System.Text;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class ConsumerProtocolTests
{
    private static byte[] Assignment(params (string Topic, int[] Partitions)[] topics)
    {
        var bytes = new List<byte>();
        void Int16(short v) { var b = new byte[2]; BinaryPrimitives.WriteInt16BigEndian(b, v); bytes.AddRange(b); }
        void Int32(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32BigEndian(b, v); bytes.AddRange(b); }

        Int16(1);
        Int32(topics.Length);
        foreach (var (topic, partitions) in topics)
        {
            Int16((short)topic.Length);
            bytes.AddRange(Encoding.UTF8.GetBytes(topic));
            Int32(partitions.Length);
            partitions.ToList().ForEach(Int32);
        }

        Int32(-1); // no user data
        return [.. bytes];
    }

    [Fact]
    public void Parses_topics_and_partitions() =>
        Assert.Equal(
            [new TopicPartitionId("orders", 0), new TopicPartitionId("orders", 5), new TopicPartitionId("payments", 2)],
            ConsumerProtocol.ParseAssignment(Assignment(("orders", [0, 5]), ("payments", [2]))));

    [Fact]
    public void Null_and_empty_mean_no_assignment()
    {
        Assert.Empty(ConsumerProtocol.ParseAssignment(null));
        Assert.Empty(ConsumerProtocol.ParseAssignment([]));
    }

    [Fact]
    public void Truncated_data_is_rejected_not_guessed()
    {
        var data = Assignment(("orders", [0, 1]));
        Assert.Throws<FormatException>(() => ConsumerProtocol.ParseAssignment(data[..10]));
    }
}
