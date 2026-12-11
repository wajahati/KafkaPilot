using System.Buffers.Binary;
using System.Text;
using KafkaPilot.Core;

namespace KafkaPilot.Infrastructure;

/// <summary>Decodes what a classic-protocol group member was assigned.</summary>
public static class ConsumerProtocol
{
    /// <summary>
    /// Parses a ConsumerProtocolAssignment: int16 version, then topics (name, partitions), then user data.
    /// Null or empty input means no assignment.
    /// </summary>
    public static IReadOnlyList<TopicPartitionId> ParseAssignment(byte[]? assignment)
    {
        if (assignment is null || assignment.Length == 0)
        {
            return [];
        }

        var data = assignment.AsSpan();
        var position = 2; // version
        var topics = ReadInt32(data, ref position);
        var result = new List<TopicPartitionId>();
        for (var t = 0; t < topics; t++)
        {
            var length = BinaryPrimitives.ReadInt16BigEndian(Take(data, ref position, 2));
            var name = Encoding.UTF8.GetString(Take(data, ref position, length));
            var partitions = ReadInt32(data, ref position);
            for (var p = 0; p < partitions; p++)
            {
                result.Add(new(name, ReadInt32(data, ref position)));
            }
        }

        return result;
    }

    private static int ReadInt32(ReadOnlySpan<byte> data, ref int position) =>
        BinaryPrimitives.ReadInt32BigEndian(Take(data, ref position, 4));

    private static ReadOnlySpan<byte> Take(ReadOnlySpan<byte> data, ref int position, int count)
    {
        if (count < 0 || position + count > data.Length)
        {
            throw new FormatException("Malformed consumer group assignment.");
        }

        var slice = data.Slice(position, count);
        position += count;
        return slice;
    }
}
