using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using Testcontainers.Kafka;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

/// <summary>The real server process over stdio, pointed at a real broker.</summary>
public sealed class ServerFixture : IAsyncLifetime
{
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.4.0").Build();

    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:18-alpine").Build();

    public string BootstrapServers => _kafka.GetBootstrapAddress();

    public McpClient Client { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_kafka.StartAsync(), _postgres.StartAsync());
        await using (var db = new HistoryDbContext(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql(_postgres.GetConnectionString()).Options))
        {
            await db.Database.MigrateAsync();
            db.LagSnapshots.Add(new() { Cluster = "local", GroupId = "workers", Topic = "events", Committed = 2, LogStart = 0, End = 5, CapturedAt = DateTimeOffset.UtcNow });
            await db.SaveChangesAsync();
        }

        var servers = _kafka.GetBootstrapAddress();

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = servers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = "events", NumPartitions = 1, ReplicationFactor = 1 }]);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = servers }).Build();
        for (var i = 0; i < 5; i++)
        {
            await producer.ProduceAsync("events", new Message<Null, string> { Value = $"{i}" });
        }

        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = servers,
            GroupId = "workers",
            EnableAutoCommit = false,
        }).Build();
        consumer.Commit([new TopicPartitionOffset("events", 0, 2)]);
        consumer.Close();

        Client = await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = new Dictionary<string, string?>
            {
                ["KafkaPilot__Kafka__BootstrapServers"] = servers,
                ["KafkaPilot__Database__ConnectionString"] = _postgres.GetConnectionString(),
            },
        }));
    }

    public async ValueTask DisposeAsync()
    {
        if (Client is not null)
        {
            await Client.DisposeAsync();
        }

        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

public class ToolTests(ServerFixture server) : IClassFixture<ServerFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ValueTask<CallToolResult> Call(string tool, params (string Name, object? Value)[] arguments) =>
        server.Client.CallToolAsync(tool, arguments.ToDictionary(a => a.Name, a => a.Value), cancellationToken: Ct);

    private static string Text(CallToolResult result) => string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));

    [Fact]
    public async Task Discovers_only_read_only_tools()
    {
        var tools = await server.Client.ListToolsAsync(cancellationToken: Ct);

        Assert.Equal(
            ["analyze_consumer_lag", "analyze_consumer_performance", "describe_cluster", "describe_consumer_group", "describe_topic",
             "generate_incident_report", "get_cluster_health", "get_consumer_lag_history", "get_topic_configuration", "list_brokers",
             "list_consumer_groups", "list_topics", "run_cluster_diagnostics", "run_consumer_group_diagnostics"],
            tools.Select(t => t.Name).Order());
        // Only the incident report writes, and only to KafkaPilot's own database.
        Assert.All(tools.Where(t => t.Name != "generate_incident_report"), t => Assert.True(t.ProtocolTool.Annotations?.ReadOnlyHint));
        var report = tools.Single(t => t.Name == "generate_incident_report").ProtocolTool.Annotations;
        Assert.Equal((false, false), (report?.ReadOnlyHint, report?.DestructiveHint));
    }

    [Fact]
    public async Task Reports_lag_computed_by_the_server()
    {
        var result = await Call("analyze_consumer_lag", ("groupId", "workers"));

        Assert.NotEqual(true, result.IsError);
        var report = result.StructuredContent!.Value;
        Assert.Equal(3, report.GetProperty("totalLag").GetInt64());
        Assert.Equal("Empty", report.GetProperty("state").GetString());
        var partition = report.GetProperty("lag").GetProperty("partitions")[0];
        Assert.Equal("Ok", partition.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Returns_recorded_history_and_admits_it_is_too_short_for_a_trend()
    {
        var result = await Call("get_consumer_lag_history", ("groupId", "workers"));

        Assert.True(result.IsError != true, Text(result));
        var report = result.StructuredContent!.Value;
        Assert.Equal(3, report.GetProperty("points")[0].GetProperty("totalLag").GetInt64());
        Assert.Equal("InsufficientData", report.GetProperty("trend").GetProperty("direction").GetString());
    }

    [Fact]
    public async Task Diagnostics_find_the_inactive_group_and_name_what_they_could_not_collect()
    {
        var result = await Call("run_consumer_group_diagnostics", ("groupId", "workers"));

        Assert.True(result.IsError != true, Text(result));
        var report = result.StructuredContent!.Value;
        var inactive = report.GetProperty("findings").EnumerateArray().Single(f => f.GetProperty("ruleId").GetString() == "ConsumerGroupInactive");
        Assert.Equal("Warning", inactive.GetProperty("severity").GetString());
        Assert.Equal("ConfirmedObservation", inactive.GetProperty("kind").GetString());
        Assert.NotEmpty(inactive.GetProperty("evidence").EnumerateArray());
        Assert.NotEmpty(inactive.GetProperty("recommendedActions").EnumerateArray());
        Assert.Contains(report.GetProperty("evidenceGaps").EnumerateArray(), g => g.GetString()!.Contains("Application metrics are not configured"));
    }

    [Fact]
    public async Task Incident_report_is_generated_and_saved()
    {
        var result = await Call("generate_incident_report", ("groupId", "workers"));

        Assert.True(result.IsError != true, Text(result));
        var report = result.StructuredContent!.Value;
        Assert.StartsWith("Consumer group 'workers'", report.GetProperty("title").GetString());
        Assert.Contains("ConsumerGroupInactive", report.GetProperty("markdown").GetString());
        Assert.True(report.GetProperty("storedId").GetInt64() > 0);
    }

    [Fact]
    public async Task Cluster_diagnostics_report_a_healthy_single_broker_cluster()
    {
        var result = await Call("run_cluster_diagnostics");

        Assert.True(result.IsError != true, Text(result));
        Assert.Empty(result.StructuredContent!.Value.GetProperty("findings").EnumerateArray());
    }

    /// <summary>
    /// Regression: diagnostics must observe only. Every tool, including the one that saves a report, is run
    /// against a group that has a committed offset; offsets, group state and the list of groups must not change.
    /// </summary>
    [Fact]
    public async Task No_tool_changes_committed_offsets_group_state_or_creates_groups()
    {
        var (offsetsBefore, groupsBefore) = Snapshot();

        foreach (var (tool, arguments) in new (string, (string, object?)[])[]
        {
            ("get_cluster_health", []), ("describe_cluster", []), ("list_brokers", []), ("list_topics", []),
            ("describe_topic", [("topic", "events")]), ("get_topic_configuration", [("topic", "events")]),
            ("list_consumer_groups", []), ("describe_consumer_group", [("groupId", "workers")]),
            ("analyze_consumer_lag", [("groupId", "workers")]), ("analyze_consumer_lag", [("groupId", "workers"), ("basis", "LastStableOffset")]),
            ("get_consumer_lag_history", [("groupId", "workers")]),
            ("run_consumer_group_diagnostics", [("groupId", "workers")]), ("run_cluster_diagnostics", []),
            ("generate_incident_report", [("groupId", "workers")]),
        })
        {
            Assert.True((await Call(tool, arguments)).IsError != true, tool);
        }

        var (offsetsAfter, groupsAfter) = Snapshot();
        Assert.Equal(offsetsBefore, offsetsAfter);
        Assert.Equal(groupsBefore, groupsAfter);
        Assert.Equal(2, offsetsAfter.Single(o => o.Partition == 0).Offset.Value); // the value the fixture committed

        (List<TopicPartitionOffset> Offsets, List<string> Groups) Snapshot()
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = server.BootstrapServers }).Build();
            using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = server.BootstrapServers, GroupId = "workers" }).Build();
            var offsets = consumer.Committed([new TopicPartition("events", 0)], TimeSpan.FromSeconds(10));
            var groups = admin.ListGroups(TimeSpan.FromSeconds(10)).Select(g => $"{g.Group}/{g.State}/{g.Members.Count}").Order().ToList();
            return (offsets, groups);
        }
    }

    [Fact]
    public async Task Every_tool_succeeds_against_a_real_broker()
    {
        foreach (var (tool, arguments) in new (string, (string, object?)[])[]
        {
            ("get_cluster_health", []), ("describe_cluster", []), ("list_brokers", []), ("list_topics", []),
            ("describe_topic", [("topic", "events")]), ("get_topic_configuration", [("topic", "events")]),
            ("list_consumer_groups", []), ("describe_consumer_group", [("groupId", "workers")]),
        })
        {
            var result = await Call(tool, arguments);
            Assert.True(result.IsError != true, $"{tool}: {Text(result)}");
        }
    }

    [Theory]
    [InlineData("describe_topic", "topic", "../etc", "Invalid topic name")]
    [InlineData("describe_topic", "topic", "missing", "was not found")]
    [InlineData("analyze_consumer_lag", "groupId", " ", "Invalid consumer group id")]
    [InlineData("analyze_consumer_lag", "groupId", "missing", "was not found")]
    [InlineData("run_consumer_group_diagnostics", "groupId", " ", "Invalid consumer group id")]
    [InlineData("generate_incident_report", "groupId", "missing", "was not found")]
    public async Task Rejects_bad_input_with_a_usable_message(string tool, string name, string value, string expected)
    {
        var result = await Call(tool, (name, value));

        Assert.True(result.IsError);
        Assert.Contains(expected, Text(result));
    }
}
