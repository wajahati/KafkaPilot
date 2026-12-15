using System.Diagnostics;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.EndToEnd;

/// <summary>
/// Lag is asked about exactly when a broker is down. The all-brokers group listing fails as a whole then, so reading one group must
/// not depend on it. Opt in with KAFKAPILOT_E2E=1; it needs the lab (LabFixture starts it) and stops one broker briefly.
/// </summary>
[Collection(LabCollection.Name)]
public class GroupReadsDuringOutageTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_consumer_group_can_still_be_read_while_a_broker_is_down()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") == "1", "Set KAFKAPILOT_E2E=1 to run against the Docker lab.");
        await using var mcp = await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = new Dictionary<string, string?> { ["KafkaPilot__Kafka__BootstrapServers"] = "localhost:9092,localhost:9093,localhost:9094" },
        }), cancellationToken: Ct);
        // A group of the lab's demo consumers.
        const string group = "order-processing";
        const string container = "kafkapilot-kafka-3-1";
        // The client must already be connected to the broker that stops: one that never saw it is not affected. The first call
        // can fail while the client connects (localhost resolves to IPv6 first and is refused), and on a lab that has only just
        // started the demo consumer may not have joined the group yet, so it is repeated for a minute.
        var attempts = 0;
        CallToolResult warm;
        do
        {
            warm = await mcp.CallToolAsync("analyze_consumer_lag", new Dictionary<string, object?> { ["groupId"] = group }, cancellationToken: Ct);
            attempts++;
        }
        while (warm.IsError == true && attempts < 60 && await Pause());
        Assert.True(warm.IsError != true, string.Concat(warm.Content.OfType<TextContentBlock>().Select(c => c.Text)));
        try
        {
            await Lab.Docker("stop", container);

            var report = (await ReadAsync("analyze_consumer_lag", new Dictionary<string, object?> { ["groupId"] = group })).StructuredContent!.Value;
            Assert.Equal(group, report.GetProperty("lag").GetProperty("groupId").GetString());
            Assert.True(report.GetProperty("knownPartitions").GetInt32() > 0);

            var listed = await ReadAsync("list_consumer_groups", new Dictionary<string, object?>());
            Assert.Contains(group, string.Concat(listed.Content.OfType<TextContentBlock>().Select(c => c.Text)));
        }
        finally
        {
            await Lab.Docker("start", container);
            await Lab.WaitUntilBrokersAreHealthyAsync();
        }

        static async Task<bool> Pause()
        {
            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
            return true;
        }

        // The group's coordinator may be the stopped broker, so allow for the move to another one.
        async Task<CallToolResult> ReadAsync(string tool, Dictionary<string, object?> arguments)
        {
            var deadline = Stopwatch.StartNew();
            while (true)
            {
                var result = await mcp.CallToolAsync(tool, arguments, cancellationToken: Ct);
                if (result.IsError != true || deadline.Elapsed > TimeSpan.FromSeconds(60))
                {
                    Assert.True(result.IsError != true, $"{tool}: {string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text))}");
                    return result;
                }

                await Task.Delay(TimeSpan.FromSeconds(2), Ct);
            }
        }
    }
}
