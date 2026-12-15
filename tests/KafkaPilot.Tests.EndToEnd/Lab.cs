using System.Diagnostics;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.EndToEnd;

/// <summary>
/// Every end-to-end test uses the same Docker lab and some of them stop or pause a broker, so they run one at a time: they
/// share this collection. The lab is started once, before the first of them, and not by whichever test happens to run first.
/// Tests that are not opted in with KAFKAPILOT_E2E=1 skip themselves, and then the lab is not started either.
/// </summary>
[CollectionDefinition(Name)]
public sealed class LabCollection : ICollectionFixture<LabFixture>
{
    public const string Name = "Docker lab";
}

/// <summary>Runs ./scripts/lab-up.sh, which returns once all brokers are healthy, the topics exist and the applications are up.</summary>
public sealed class LabFixture : IAsyncLifetime
{
    public async ValueTask InitializeAsync()
    {
        if (Environment.GetEnvironmentVariable("KAFKAPILOT_E2E") != "1")
        {
            return;
        }

        var root = RepositoryRoot();
        var start = new ProcessStartInfo(Path.Combine(root, "scripts", "lab-up.sh")) { WorkingDirectory = root, RedirectStandardOutput = true, RedirectStandardError = true };
        using var process = Process.Start(start)!;
        var output = new List<string>();
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) { output.Add(e.Data); } };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) { output.Add(e.Data); } };
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        await process.WaitForExitAsync(timeout.Token);
        Assert.True(process.ExitCode == 0, $"lab-up.sh exited with {process.ExitCode}:\n{string.Join('\n', output.TakeLast(30))}");
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static string RepositoryRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "docker-compose.yml")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new InvalidOperationException("docker-compose.yml not found above the test binaries.");
    }
}

/// <summary>What the tests that stop or pause a broker need.</summary>
internal static class Lab
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    /// Repeats a lag read for up to a minute until it works. The first call can fail while the client connects (localhost resolves
    /// to IPv6 first and is refused), and on a lab that has only just started a demo consumer may not have joined its group yet.
    /// </summary>
    public static async Task WaitUntilGroupIsReadableAsync(McpClient mcp, string group)
    {
        var attempts = 0;
        CallToolResult result;
        do
        {
            result = await mcp.CallToolAsync("analyze_consumer_lag", new Dictionary<string, object?> { ["groupId"] = group }, cancellationToken: Ct);
            attempts++;
        }
        while (result.IsError == true && attempts < 60 && await PauseAsync());
        Assert.True(result.IsError != true, $"Group '{group}' was still not readable after {attempts} attempts: {string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text))}");

        static async Task<bool> PauseAsync()
        {
            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
            return true;
        }
    }

    public static async Task<string> Docker(params string[] arguments)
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

    /// <summary>
    /// Waits, for up to two minutes, until the brokers' health checks pass again after a test stopped or paused one. The next test
    /// then starts on the lab as it was found. It gives up quietly after that, so it can run in a finally block without hiding the
    /// test's own failure.
    /// </summary>
    public static async Task WaitUntilBrokersAreHealthyAsync()
    {
        var waited = Stopwatch.StartNew();
        while (waited.Elapsed < TimeSpan.FromMinutes(2))
        {
            var states = await Docker("inspect", "--format", "{{.State.Health.Status}}", "kafkapilot-kafka-1-1", "kafkapilot-kafka-2-1", "kafkapilot-kafka-3-1");
            if (states.Split('\n', StringSplitOptions.RemoveEmptyEntries).All(state => state.Trim() == "healthy"))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromSeconds(2), Ct);
        }
    }
}
