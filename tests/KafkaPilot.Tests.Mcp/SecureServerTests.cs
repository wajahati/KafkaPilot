using System.Diagnostics;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using KafkaPilot.Tests.Integration.Secure;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

/// <summary>
/// The real server process, configured the way a user configures it (environment variables) for a cluster that requires
/// TLS and a login, called through MCP like any client would.
/// </summary>
public class SecureServerTests(SecureKafkaFixture kafka) : IClassFixture<SecureKafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<McpClient> StartAsync(string user, string password)
    {
        var env = new Dictionary<string, string?>
        {
            ["KafkaPilot__Kafka__BootstrapServers"] = $"localhost:{kafka.SaslPort}",
            ["KafkaPilot__Kafka__RequestTimeout"] = "00:00:05",
            ["KafkaPilot__Kafka__Properties__security.protocol"] = "SASL_SSL",
            ["KafkaPilot__Kafka__Properties__sasl.mechanism"] = "PLAIN",
            ["KafkaPilot__Kafka__Properties__sasl.username"] = user,
            ["KafkaPilot__Kafka__Properties__sasl.password"] = password,
            ["KafkaPilot__Kafka__Properties__ssl.ca.location"] = kafka.CaFile,
            ["KafkaPilot__Messages__AllowedTopics"] = SecureKafkaFixture.Topic,
        };
        return await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = env,
        }), cancellationToken: Ct);
    }

    private static string Text(CallToolResult result) => result.StructuredContent?.GetRawText() ?? string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));

    [Fact]
    public async Task Tools_read_a_secured_cluster_when_it_is_configured_through_environment_variables()
    {
        await using var client = await StartAsync("admin", SecureKafkaFixture.AdminPassword);

        var topics = await client.CallToolAsync("list_topics", new Dictionary<string, object?>(), cancellationToken: Ct);
        var group = await client.CallToolAsync("describe_consumer_group", new Dictionary<string, object?> { ["groupId"] = SecureKafkaFixture.Group }, cancellationToken: Ct);
        var lag = await client.CallToolAsync("analyze_consumer_lag", new Dictionary<string, object?> { ["groupId"] = SecureKafkaFixture.Group }, cancellationToken: Ct);
        var messages = await client.CallToolAsync("inspect_messages", new Dictionary<string, object?> { ["topic"] = SecureKafkaFixture.Topic, ["partition"] = 0, ["limit"] = 3 }, cancellationToken: Ct);

        Assert.True(topics.IsError != true, Text(topics));
        Assert.Contains("events", Text(topics));
        Assert.True(group.IsError != true, Text(group));
        Assert.Contains("Empty", Text(group));
        Assert.True(lag.IsError != true, Text(lag));
        Assert.True(messages.IsError != true, Text(messages));
        Assert.Equal(["7", "8", "9"], messages.StructuredContent!.Value.GetProperty("messages").EnumerateArray().Select(m => m.GetProperty("value").GetString()));
    }

    [Fact]
    public async Task A_refused_login_comes_back_as_a_tool_error_that_names_the_reason_without_the_password()
    {
        const string password = "definitely-not-the-password";
        await using var client = await StartAsync("admin", password);

        var started = Stopwatch.StartNew();
        var result = await client.CallToolAsync("describe_cluster", new Dictionary<string, object?>(), cancellationToken: Ct);

        Assert.True(result.IsError);
        Assert.Contains("Authentication failed", Text(result));
        Assert.DoesNotContain(password, Text(result));
        Assert.True(started.Elapsed < TimeSpan.FromSeconds(15), $"took {started.Elapsed}");
    }
}
