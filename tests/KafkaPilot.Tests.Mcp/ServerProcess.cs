using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

namespace KafkaPilot.Tests.Mcp;

/// <summary>The real server executable, started as an operating-system process in HTTP mode.</summary>
public sealed class ServerProcess : IAsyncDisposable
{
    private readonly Process _process;
    private readonly List<string> _stderr = [];

    private ServerProcess(Process process, int port)
    {
        _process = process;
        Port = port;
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) { lock (_stderr) { _stderr.Add(e.Data); } } };
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) { lock (_stderr) { _stderr.Add(e.Data); } } };
    }

    public int Port { get; }

    public Uri Endpoint => new($"http://127.0.0.1:{Port}/mcp");

    public Uri Health => new($"http://127.0.0.1:{Port}/health");

    public string Output { get { lock (_stderr) { return string.Join('\n', _stderr); } } }

    public static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static Process Create(IEnumerable<string> arguments, Dictionary<string, string?> environment)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardError = true, RedirectStandardOutput = true };
        start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll"));
        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        foreach (var (key, value) in environment)
        {
            start.Environment[key] = value;
        }

        return new Process { StartInfo = start };
    }

    /// <summary>Starts the HTTP transport and waits until /health answers.</summary>
    public static async Task<ServerProcess> StartAsync(Dictionary<string, string?> environment, CancellationToken cancellationToken)
    {
        var port = FreePort();
        var env = new Dictionary<string, string?>(environment)
        {
            ["KafkaPilot__Transport"] = "Http",
            ["KafkaPilot__Http__Urls"] = $"http://127.0.0.1:{port}",
        };
        var server = new ServerProcess(Create([], env), port);
        server._process.Start();
        server._process.BeginErrorReadLine();
        server._process.BeginOutputReadLine();

        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        var deadline = Stopwatch.StartNew();
        while (deadline.Elapsed < TimeSpan.FromSeconds(40))
        {
            if (server._process.HasExited)
            {
                throw new InvalidOperationException($"Server exited with {server._process.ExitCode} before it was ready:\n{server.Output}");
            }

            try
            {
                if ((await http.GetAsync(server.Health, cancellationToken)).IsSuccessStatusCode)
                {
                    return server;
                }
            }
            catch (HttpRequestException)
            {
                // not listening yet
            }

            await Task.Delay(200, cancellationToken);
        }

        await server.DisposeAsync();
        throw new TimeoutException($"Server did not become ready:\n{server.Output}");
    }

    /// <summary>Runs the executable to completion (for startup refusals and --generate-key).</summary>
    public static async Task<(int ExitCode, string Output)> RunToExitAsync(Dictionary<string, string?> environment, string[] arguments, CancellationToken cancellationToken)
    {
        var server = new ServerProcess(Create(arguments, environment), 0);
        server._process.Start();
        server._process.BeginErrorReadLine();
        server._process.BeginOutputReadLine();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(40));
        await server._process.WaitForExitAsync(timeout.Token);
        server._process.WaitForExit(); // flush redirected output
        return (server._process.ExitCode, server.Output);
    }

    public async ValueTask DisposeAsync()
    {
        if (!_process.HasExited)
        {
            _process.Kill(entireProcessTree: true);
            await _process.WaitForExitAsync();
        }

        _process.Dispose();
    }
}
