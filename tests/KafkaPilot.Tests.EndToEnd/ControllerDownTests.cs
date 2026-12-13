using System.Diagnostics;
using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.EndToEnd;

/// <summary>
/// A diagnostics tool is asked about the cluster exactly when a broker is down. Opt in with KAFKAPILOT_E2E=1; it needs the lab
/// (./scripts/lab-up.sh) and stops one broker briefly.
/// This guards the behaviour, but it does not reliably catch the original defect: DescribeCluster waiting 10 to 45 s for a dead
/// controller showed up in the lab's API container (Docker DNS) and only sometimes from the host network. Without the fallback in
/// KafkaReader.DescribeClusterAsync this test was seen to pass.
/// </summary>
public class ControllerDownTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Cluster_diagnostics_still_answer_quickly_when_the_active_controller_broker_stops()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") == "1", "Set KAFKAPILOT_E2E=1 to run against the Docker lab.");
        var leader = (await Docker("exec", "kafkapilot-kafka-1-1", "/opt/kafka/bin/kafka-metadata-quorum.sh", "--bootstrap-server", "kafka-1:29092", "describe", "--status"))
            .Split('\n').Select(l => l.Split(':', 2)).Where(p => p[0].Trim() == "LeaderId").Select(p => p[1].Trim()).Single();
        var container = $"kafkapilot-kafka-{leader}-1";

        await using var mcp = await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = new Dictionary<string, string?> { ["KafkaPilot__Kafka__BootstrapServers"] = "localhost:9092,localhost:9093,localhost:9094" },
        }), cancellationToken: Ct);
        // The client must already know the controller; one that connects afterwards never waits for it.
        Assert.True((await mcp.CallToolAsync("get_cluster_metrics", new Dictionary<string, object?>(), cancellationToken: Ct)).IsError != true);
        try
        {
            await Docker("stop", container);
            var started = Stopwatch.StartNew();

            var result = await mcp.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);

            Assert.True(result.IsError != true, string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text)));
            Assert.True(started.Elapsed < TimeSpan.FromSeconds(10), $"took {started.Elapsed}");
            Assert.Contains(result.StructuredContent!.Value.GetProperty("findings").EnumerateArray(), f => f.GetProperty("ruleId").GetString() == "UnderReplicatedPartitions");
        }
        finally
        {
            await Docker("start", container);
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
