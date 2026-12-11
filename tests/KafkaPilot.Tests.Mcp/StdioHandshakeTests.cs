using ModelContextProtocol.Client;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

public class StdioHandshakeTests
{
    [Fact]
    public async Task Server_completes_the_mcp_handshake_over_stdio()
    {
        var server = Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll");
        var transport = new StdioClientTransport(new() { Command = "dotnet", Arguments = [server] });

        await using var client = await McpClient.CreateAsync(transport, cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal("KafkaPilot.McpServer", client.ServerInfo?.Name);
    }

    [Fact]
    public async Task Calls_over_the_rate_limit_are_refused()
    {
        var server = Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll");
        var transport = new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [server],
            EnvironmentVariables = new Dictionary<string, string?> { ["KafkaPilot__RateLimit__CallsPerMinute"] = "1" },
        });
        var ct = TestContext.Current.CancellationToken;
        await using var client = await McpClient.CreateAsync(transport, cancellationToken: ct);
        var arguments = new Dictionary<string, object?> { ["topic"] = "not valid" }; // rejected before Kafka is contacted

        var first = await client.CallToolAsync("describe_topic", arguments, cancellationToken: ct);
        var second = await client.CallToolAsync("describe_topic", arguments, cancellationToken: ct);

        Assert.Contains("Invalid topic name", Text(first));
        Assert.Contains("Rate limit exceeded", Text(second));

        static string Text(ModelContextProtocol.Protocol.CallToolResult r) =>
            string.Concat(r.Content.OfType<ModelContextProtocol.Protocol.TextContentBlock>().Select(c => c.Text));
    }

    [Fact]
    public async Task History_tool_says_how_to_enable_history_when_no_database_is_configured()
    {
        var server = Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll");
        var ct = TestContext.Current.CancellationToken;
        await using var client = await McpClient.CreateAsync(
            new StdioClientTransport(new() { Command = "dotnet", Arguments = [server] }), cancellationToken: ct);

        var result = await client.CallToolAsync("get_consumer_lag_history",
            new Dictionary<string, object?> { ["groupId"] = "any" }, cancellationToken: ct);

        Assert.True(result.IsError);
        Assert.Contains("not configured", string.Concat(result.Content.OfType<ModelContextProtocol.Protocol.TextContentBlock>().Select(c => c.Text)));
    }
}
