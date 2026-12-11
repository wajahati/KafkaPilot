using System.Net;
using System.Net.Http.Headers;
using System.Text;
using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Microsoft.EntityFrameworkCore;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

/// <summary>The Streamable HTTP transport, as a real process reached over real sockets.</summary>
[Collection(ServerCollection.Name)]
public sealed class HttpTransportTests(ServerFixture kafka) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly string _fullKey = ApiKeyAuthenticator.Generate().Key;
    private readonly string _readerKey = ApiKeyAuthenticator.Generate().Key;
    private ServerProcess _server = null!;

    private Dictionary<string, string?> Environment(Dictionary<string, string?>? extra = null)
    {
        var env = new Dictionary<string, string?>
        {
            ["KafkaPilot__Kafka__BootstrapServers"] = kafka.BootstrapServers,
            ["KafkaPilot__Database__ConnectionString"] = kafka.ConnectionString,
            ["KafkaPilot__Http__Keys__full__Hash"] = ApiKeyAuthenticator.HashOf(_fullKey),
            ["KafkaPilot__Http__Keys__reader__Hash"] = ApiKeyAuthenticator.HashOf(_readerKey),
            ["KafkaPilot__Http__Keys__reader__Categories"] = "Read",
        };
        foreach (var (key, value) in extra ?? [])
        {
            env[key] = value;
        }

        return env;
    }

    public async ValueTask InitializeAsync() => _server = await ServerProcess.StartAsync(Environment(), Ct);

    public async ValueTask DisposeAsync() => await _server.DisposeAsync();

    private static Task<McpClient> ConnectAsync(Uri endpoint, string? key) => McpClient.CreateAsync(new HttpClientTransport(new()
    {
        Endpoint = endpoint,
        TransportMode = HttpTransportMode.StreamableHttp,
        AdditionalHeaders = key is null ? null : new Dictionary<string, string> { ["Authorization"] = $"Bearer {key}" },
    }), cancellationToken: Ct);

    private static async Task<HttpResponseMessage> PostInitializeAsync(Uri endpoint, string? authorization, string? origin = null)
    {
        using var http = new HttpClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint)
        {
            Content = new StringContent("""{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}""", Encoding.UTF8, "application/json"),
        };
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        if (authorization is not null)
        {
            request.Headers.TryAddWithoutValidation("Authorization", authorization);
        }

        if (origin is not null)
        {
            request.Headers.TryAddWithoutValidation("Origin", origin);
        }

        return await http.SendAsync(request, Ct);
    }

    [Fact]
    public async Task Requests_without_a_valid_key_are_refused_with_a_bearer_challenge()
    {
        foreach (var header in new string?[] { null, "Bearer wrong-key", "Basic dXNlcjpwYXNz", "Bearer" })
        {
            var response = await PostInitializeAsync(_server.Endpoint, header);

            Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
            Assert.Contains("Bearer", response.Headers.WwwAuthenticate.ToString());
        }
    }

    [Fact]
    public async Task A_valid_key_completes_the_handshake_and_calls_tools_over_http()
    {
        await using var client = await ConnectAsync(_server.Endpoint, _fullKey);

        Assert.Equal("KafkaPilot.McpServer", client.ServerInfo?.Name);
        var tools = await client.ListToolsAsync(cancellationToken: Ct);
        Assert.Contains(tools, t => t.Name == "run_cluster_diagnostics");
        var result = await client.CallToolAsync("list_topics", new Dictionary<string, object?>(), cancellationToken: Ct);
        Assert.True(result.IsError != true);
        Assert.Contains("events", result.StructuredContent!.Value.GetRawText());
    }

    [Fact]
    public async Task Health_answers_without_a_key_and_reveals_nothing()
    {
        using var http = new HttpClient();

        var response = await http.GetAsync(_server.Health, Ct);

        Assert.Equal(("ok", HttpStatusCode.OK), (await response.Content.ReadAsStringAsync(Ct), response.StatusCode));
    }

    [Fact]
    public async Task A_foreign_host_header_is_refused_to_stop_dns_rebinding()
    {
        using var http = new HttpClient();
        using var request = new HttpRequestMessage(HttpMethod.Get, _server.Health);
        request.Headers.Host = "evil.example";

        var response = await http.SendAsync(request, Ct);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Browser_origins_are_refused_even_with_a_valid_key()
    {
        var withOrigin = await PostInitializeAsync(_server.Endpoint, $"Bearer {_fullKey}", "http://evil.example");
        var withoutOrigin = await PostInitializeAsync(_server.Endpoint, $"Bearer {_fullKey}");

        Assert.Equal(HttpStatusCode.Forbidden, withOrigin.StatusCode);
        Assert.Equal(HttpStatusCode.OK, withoutOrigin.StatusCode);
    }

    [Fact]
    public async Task A_key_limited_to_read_sees_and_may_call_only_read_tools_and_the_audit_names_the_key()
    {
        await using var reader = await ConnectAsync(_server.Endpoint, _readerKey);
        await using var full = await ConnectAsync(_server.Endpoint, _fullKey);

        var readerTools = (await reader.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        var fullTools = (await full.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        Assert.Contains("list_topics", readerTools);
        Assert.DoesNotContain("run_cluster_diagnostics", readerTools);
        Assert.DoesNotContain("inspect_messages", readerTools);
        Assert.Contains("run_cluster_diagnostics", fullTools);

        var refused = await reader.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);
        Assert.True(refused.IsError);
        Assert.Contains("API key 'reader' does not have", string.Concat(refused.Content.OfType<TextContentBlock>().Select(c => c.Text)));
        Assert.True((await full.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct)).IsError != true);

        await using var db = new HistoryDbContext(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql(kafka.ConnectionString).Options);
        var rows = await db.AuditLogs.AsNoTracking().Where(a => a.Tool == "run_cluster_diagnostics").ToListAsync(Ct);
        Assert.Contains(rows, r => r.Caller == "reader" && r.Outcome == "denied");
        Assert.Contains(rows, r => r.Caller == "full" && r.Outcome == "ok");
    }

    [Fact]
    public async Task Rate_limits_are_per_caller()
    {
        await using var limited = await ServerProcess.StartAsync(Environment(new() { ["KafkaPilot__RateLimit__CallsPerMinute"] = "2" }), Ct);
        await using var full = await ConnectAsync(limited.Endpoint, _fullKey);
        await using var reader = await ConnectAsync(limited.Endpoint, _readerKey);
        var arguments = new Dictionary<string, object?>();

        var results = new List<bool>();
        for (var i = 0; i < 3; i++)
        {
            results.Add((await full.CallToolAsync("list_brokers", arguments, cancellationToken: Ct)).IsError != true);
        }

        Assert.Equal([true, true, false], results);
        Assert.True((await reader.CallToolAsync("list_brokers", arguments, cancellationToken: Ct)).IsError != true); // another caller still has its own allowance
    }

    [Theory]
    [InlineData("no keys", "", "--generate-key")]
    [InlineData("malformed hash", "KafkaPilot__Http__Keys__a__Hash=not-a-hash", "64 hex characters")]
    [InlineData("unknown category", "KafkaPilot__Http__Keys__a__Categories=Admin", "unknown category 'Admin'")]
    [InlineData("plain http on all interfaces", "KafkaPilot__Http__Urls=http://0.0.0.0:18999", "Refusing to serve plain HTTP")]
    public async Task Unsafe_configuration_stops_the_server_before_it_listens(string name, string setting, string expected)
    {
        var env = new Dictionary<string, string?> { ["KafkaPilot__Transport"] = "Http", ["KafkaPilot__Http__Urls"] = $"http://127.0.0.1:{ServerProcess.FreePort()}" };
        if (name != "no keys")
        {
            env["KafkaPilot__Http__Keys__a__Hash"] = ApiKeyAuthenticator.HashOf("k");
        }

        if (setting.Length > 0)
        {
            var (key, value) = (setting[..setting.IndexOf('=')], setting[(setting.IndexOf('=') + 1)..]);
            env[key] = value;
        }

        var (exitCode, output) = await ServerProcess.RunToExitAsync(env, [], Ct);

        Assert.Equal(1, exitCode);
        Assert.Contains(expected, output);
    }

    [Fact]
    public async Task Generated_keys_work_and_only_their_hash_is_printed_for_configuration()
    {
        var (exitCode, output) = await ServerProcess.RunToExitAsync(new(), ["--generate-key", "ci"], Ct);

        Assert.Equal(0, exitCode);
        var key = output.Split('\n').Single(l => l.StartsWith("API key")).Split(": ")[1].Trim();
        var hash = output.Split('\n').Single(l => l.Contains("__Hash=")).Split("__Hash=")[1].Trim();
        Assert.StartsWith("kp_", key);
        Assert.Equal(ApiKeyAuthenticator.HashOf(key), hash);
        Assert.Contains("KafkaPilot__Http__Keys__ci__Hash=", output);
    }
}
