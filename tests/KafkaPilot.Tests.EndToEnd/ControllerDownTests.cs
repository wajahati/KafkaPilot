using System.Diagnostics;
using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.EndToEnd;

/// <summary>
/// A diagnostics tool is asked about the cluster exactly when a broker is down. Opt in with KAFKAPILOT_E2E=1; it needs the lab
/// (./scripts/lab-up.sh) and pauses one broker briefly.
/// On KRaft the "controller" the client asks for DescribeCluster is a routing broker picked by the cluster, not the quorum leader,
/// so the test reads it from describe_cluster. The broker is paused and not stopped: a stopped one refuses the connection at
/// once (or, in the lab's Docker DNS, disappears), and only sometimes leaves the client waiting. A paused one keeps the
/// connection open and answers nothing, which is the wait the fallback in KafkaReader.DescribeClusterAsync exists for. Without
/// the fallback this test takes the full request timeout (10 s) and fails.
/// </summary>
public class ControllerDownTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_cluster_description_does_not_wait_for_a_controller_that_stops_answering()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") == "1", "Set KAFKAPILOT_E2E=1 to run against the Docker lab.");
        await using var mcp = await StartAsync();
        var controller = (await DescribeClusterAsync(mcp)).GetProperty("controllerId").GetInt32();
        var container = $"kafkapilot-kafka-{controller}-1";
        try
        {
            await Docker("pause", container);
            var started = Stopwatch.StartNew();

            var cluster = await DescribeClusterAsync(mcp);

            Assert.True(started.Elapsed < TimeSpan.FromSeconds(6), $"took {started.Elapsed}");
            // The fallback answers from metadata, which does not name a controller.
            Assert.Equal(JsonValueKind.Null, cluster.GetProperty("controllerId").ValueKind);
            Assert.True(cluster.GetProperty("brokers").GetArrayLength() >= 2);
        }
        finally
        {
            await Docker("unpause", container);
        }
    }

    [Fact]
    public async Task Cluster_diagnostics_still_answer_when_the_controller_broker_stops()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") == "1", "Set KAFKAPILOT_E2E=1 to run against the Docker lab.");
        await using var mcp = await StartAsync();
        var container = $"kafkapilot-kafka-{(await DescribeClusterAsync(mcp)).GetProperty("controllerId").GetInt32()}-1";
        try
        {
            await Docker("stop", container);
            var started = Stopwatch.StartNew();

            var result = await mcp.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);

            Assert.True(result.IsError != true, string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text)));
            Assert.True(started.Elapsed < TimeSpan.FromSeconds(15), $"took {started.Elapsed}");
            Assert.Contains(result.StructuredContent!.Value.GetProperty("findings").EnumerateArray(), f => f.GetProperty("ruleId").GetString() == "UnderReplicatedPartitions");
        }
        finally
        {
            await Docker("start", container);
        }
    }

    private static Task<McpClient> StartAsync() => McpClient.CreateAsync(new StdioClientTransport(new()
    {
        Command = "dotnet",
        Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
        EnvironmentVariables = new Dictionary<string, string?> { ["KafkaPilot__Kafka__BootstrapServers"] = "localhost:9092,localhost:9093,localhost:9094" },
    }), cancellationToken: Ct);

    // The first calls can fail while the client connects (localhost resolves to IPv6 first and is refused), so they are repeated.
    // The client must have heard of its controller before the broker stops; one that connects afterwards never waits for it.
    private static async Task<JsonElement> DescribeClusterAsync(McpClient mcp)
    {
        for (var attempt = 1; ; attempt++)
        {
            var result = await mcp.CallToolAsync("describe_cluster", new Dictionary<string, object?>(), cancellationToken: Ct);
            if (result.IsError != true || attempt >= 10)
            {
                Assert.True(result.IsError != true, string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text)));
                return result.StructuredContent!.Value;
            }

            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
        }
    }

    internal static async Task<string> Docker(params string[] arguments)
    {
        var start = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in arguments)
        {
            start.ArgumentList.Add(a);
        }

        using var process = Process.Start(start)!;
        var error = process.StandardError.ReadToEndAsync(Ct);
        var output = await process.StandardOutput.ReadToEndAsync(Ct);
        await process.WaitForExitAsync(Ct);
        Assert.True(process.ExitCode == 0, $"docker {string.Join(' ', arguments)} exited with {process.ExitCode}: {await error}");
        return output;
    }
}
