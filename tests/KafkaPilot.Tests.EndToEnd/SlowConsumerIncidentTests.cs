using System.Diagnostics;
using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.EndToEnd;

/// <summary>
/// The whole product against the real Docker laboratory: traffic, a slow consumer, detection from real
/// evidence, an incident report, recovery, and proof that the backlog drains.
/// Opt in with KAFKAPILOT_E2E=1. It starts the lab (about 4 GB of memory) and takes several minutes.
/// </summary>
public class SlowConsumerIncidentTests
{
    private const string Group = "order-processing";
    private const string Producer = "http://localhost:8091/settings";
    private const string Consumer = "http://localhost:8092/settings";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Slow_consumer_is_detected_explained_and_recovery_is_confirmed()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") == "1", "Set KAFKAPILOT_E2E=1 to run against the Docker lab.");
        var root = RepositoryRoot();
        await RunAsync(Path.Combine(root, "scripts", "lab-up.sh"), root, TimeSpan.FromMinutes(10));

        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        await using var mcp = await StartServerAsync();
        try
        {
            // 1. Healthy baseline: normal traffic, normal consumer, no backlog left over from earlier runs.
            await ResetAsync(http);
            await EventuallyAsync("backlog from earlier runs to clear", TimeSpan.FromMinutes(4), async () => await TotalLagAsync(mcp) < 200);

            // 2. Introduce the slow consumer and wait until KafkaPilot can see it in real evidence.
            await PostAsync(http, Consumer, "processingMs=250");
            JsonElement slow = default;
            await EventuallyAsync("lag growth and a throughput shortfall to be detected", TimeSpan.FromMinutes(6), async () =>
            {
                slow = await CallAsync(mcp, "run_consumer_group_diagnostics", new() { ["groupId"] = Group, ["minutes"] = 3 });
                var rules = RuleIds(slow);
                return rules.Contains("ConsumerLagIncreasing") && rules.Contains("ConsumerThroughputBelowIngress");
            });

            // 3. The finding is backed by evidence from the application, not only from Kafka.
            var shortfall = slow.GetProperty("findings").EnumerateArray().Single(f => f.GetProperty("ruleId").GetString() == "ConsumerThroughputBelowIngress");
            var evidence = shortfall.GetProperty("evidence").EnumerateArray().ToList();
            Assert.Contains(evidence, e => e.GetProperty("source").GetString() == "lag-history" && e.GetProperty("name").GetString()!.StartsWith("ingress"));
            Assert.Contains(evidence, e => e.GetProperty("source").GetString() == "application-metrics" && e.GetProperty("name").GetString() == "p95 processing latency");
            Assert.Equal("ConfirmedObservation", shortfall.GetProperty("kind").GetString());

            // 4. Incident report: structured, saved, and naming the rules.
            var report = await CallAsync(mcp, "generate_incident_report", new() { ["groupId"] = Group, ["minutes"] = 3 });
            Assert.True(report.GetProperty("storedId").GetInt64() > 0);
            Assert.Contains("ConsumerLagIncreasing", report.GetProperty("markdown").GetString());
            Assert.NotEmpty(report.GetProperty("recommendedActions").EnumerateArray());
            Assert.NotEmpty(report.GetProperty("verificationSteps").EnumerateArray());
            var peak = await TotalLagAsync(mcp);
            Assert.True(peak > 200, $"expected a visible backlog, got {peak}");

            // 5. Recover the consumer and verify the backlog actually shrinks.
            await PostAsync(http, Consumer, "processingMs=10");
            await EventuallyAsync("the backlog to drain", TimeSpan.FromMinutes(5), async () => await TotalLagAsync(mcp) < peak / 5);

            // 6. The growth finding clears once the window only contains the recovery.
            await EventuallyAsync("the growth finding to clear", TimeSpan.FromMinutes(4), async () =>
            {
                var after = await CallAsync(mcp, "run_consumer_group_diagnostics", new() { ["groupId"] = Group, ["minutes"] = 1 });
                return !RuleIds(after).Contains("ConsumerLagIncreasing");
            });
        }
        finally
        {
            await ResetAsync(http); // never leave the lab degraded
        }
    }

    private static async Task<McpClient> StartServerAsync() => await McpClient.CreateAsync(new StdioClientTransport(new()
    {
        Command = "dotnet",
        Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
        EnvironmentVariables = new Dictionary<string, string?>
        {
            ["KafkaPilot__Kafka__BootstrapServers"] = "localhost:9092,localhost:9093,localhost:9094",
            ["KafkaPilot__Database__ConnectionString"] = "Host=localhost;Database=kafkapilot;Username=kafkapilot;Password=kafkapilot",
            ["KafkaPilot__Prometheus__Url"] = "http://localhost:9090",
        },
    }), cancellationToken: Ct);

    private static async Task<JsonElement> CallAsync(McpClient mcp, string tool, Dictionary<string, object?> arguments)
    {
        var result = await mcp.CallToolAsync(tool, arguments, cancellationToken: Ct);
        Assert.True(result.IsError != true, $"{tool}: {string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text))}");
        return result.StructuredContent!.Value.Clone();
    }

    private static async Task<long> TotalLagAsync(McpClient mcp)
    {
        var lag = await CallAsync(mcp, "analyze_consumer_lag", new() { ["groupId"] = Group });
        return lag.GetProperty("totalLag").ValueKind == JsonValueKind.Null ? long.MaxValue : lag.GetProperty("totalLag").GetInt64();
    }

    private static HashSet<string?> RuleIds(JsonElement report) =>
        report.GetProperty("findings").EnumerateArray().Select(f => f.GetProperty("ruleId").GetString()).ToHashSet();

    private static async Task ResetAsync(HttpClient http)
    {
        await PostAsync(http, Consumer, "processingMs=10&failureRate=0&databaseDelayMs=0");
        await PostAsync(http, Producer, "ratePerSecond=20&hotKeyShare=0");
    }

    private static async Task PostAsync(HttpClient http, string endpoint, string query) =>
        (await http.PostAsync($"{endpoint}?{query}", null, Ct)).EnsureSuccessStatusCode();

    private static async Task EventuallyAsync(string what, TimeSpan timeout, Func<Task<bool>> condition)
    {
        var deadline = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(deadline.Elapsed < timeout, $"Timed out after {timeout.TotalMinutes:0} min waiting for {what}.");
            await Task.Delay(TimeSpan.FromSeconds(10), Ct);
        }
    }

    private static string RepositoryRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "docker-compose.yml")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new InvalidOperationException("docker-compose.yml not found above the test binaries.");
    }

    private static async Task RunAsync(string script, string workingDirectory, TimeSpan timeout)
    {
        var start = new ProcessStartInfo(script) { WorkingDirectory = workingDirectory, RedirectStandardOutput = true, RedirectStandardError = true };
        using var process = Process.Start(start)!;
        var output = new List<string>();
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) { output.Add(e.Data); } };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) { output.Add(e.Data); } };
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(timeout);
        await process.WaitForExitAsync(cts.Token);
        Assert.True(process.ExitCode == 0, $"{Path.GetFileName(script)} exited with {process.ExitCode}:\n{string.Join('\n', output.TakeLast(30))}");
    }
}
