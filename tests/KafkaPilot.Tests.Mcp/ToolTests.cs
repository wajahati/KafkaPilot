using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using Testcontainers.Kafka;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

[CollectionDefinition(Name)]
public sealed class ServerCollection : ICollectionFixture<ServerFixture>
{
    public const string Name = "kafka-server";
}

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
        await admin.CreateTopicsAsync(
        [
            new TopicSpecification { Name = "events", NumPartitions = 1, ReplicationFactor = 1 },
            new TopicSpecification { Name = "secrets", NumPartitions = 1, ReplicationFactor = 1 },
            new TopicSpecification { Name = "events-dlq", NumPartitions = 1, ReplicationFactor = 1 },
            new TopicSpecification { Name = "not-allowed", NumPartitions = 1, ReplicationFactor = 1 },
        ]);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = servers }).Build();
        for (var i = 0; i < 5; i++)
        {
            await producer.ProduceAsync("events", new Message<Null, string> { Value = $"{i}" });
        }

        // Content that must never leave the server unredacted.
        using var raw = new ProducerBuilder<Null, byte[]>(new ProducerConfig { BootstrapServers = servers }).Build();
        foreach (var value in new[]
        {
            """{"user":"alice","email":"alice@example.com","password":"hunter2","card":"4111 1111 1111 1111"}""",
            "login ok for alice token=abc123secret",
            "ordinary event number three",
            "Authorization: Bearer abc.def.ghi",
        })
        {
            await raw.ProduceAsync("secrets", new Message<Null, byte[]> { Value = System.Text.Encoding.UTF8.GetBytes(value) });
        }

        await raw.ProduceAsync("secrets", new Message<Null, byte[]> { Value = [0xFF, 0xFE, 0x00] });
        await raw.ProduceAsync("not-allowed", new Message<Null, byte[]> { Value = System.Text.Encoding.UTF8.GetBytes("private") });
        foreach (var error in new[] { "TimeoutException", "TimeoutException", "InvalidOperationException", "TimeoutException", null })
        {
            var headers = new Headers();
            if (error is not null)
            {
                headers.Add("error-type", System.Text.Encoding.UTF8.GetBytes(error));
            }

            headers.Add("Authorization", System.Text.Encoding.UTF8.GetBytes("Bearer dlq-secret"));
            await raw.ProduceAsync("events-dlq", new Message<Null, byte[]> { Value = System.Text.Encoding.UTF8.GetBytes("""{"id":1}"""), Headers = headers });
        }

        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = servers,
            GroupId = "workers",
            EnableAutoCommit = false,
        }).Build();
        // The offsets topic is created on first use, so the very first commit can meet a coordinator that is not ready.
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                consumer.Commit([new TopicPartitionOffset("events", 0, 2)]);
                break;
            }
            catch (KafkaException e) when (attempt < 20 && e.Error.Code is ErrorCode.NotCoordinatorForGroup or ErrorCode.GroupLoadInProgress or ErrorCode.GroupCoordinatorNotAvailable)
            {
                await Task.Delay(500);
            }
        }

        consumer.Close();

        Client = await StartClientAsync();
    }

    public string ConnectionString => _postgres.GetConnectionString();

    private readonly List<McpClient> _extraClients = [];
    private readonly Dictionary<string, McpClient> _shared = [];
    private readonly SemaphoreSlim _sharedLock = new(1, 1);

    /// <summary>A server process reused across tests, started on first use with the given settings.</summary>
    public async Task<McpClient> SharedClientAsync(string key, Dictionary<string, string?> extra)
    {
        await _sharedLock.WaitAsync();
        try
        {
            if (!_shared.TryGetValue(key, out var client))
            {
                _shared[key] = client = await StartClientAsync(extra);
            }

            return client;
        }
        finally
        {
            _sharedLock.Release();
        }
    }

    /// <summary>Starts another server process against the same Kafka and database, with extra settings.</summary>
    public async Task<McpClient> StartClientAsync(Dictionary<string, string?>? extra = null)
    {
        var env = new Dictionary<string, string?>
        {
            ["KafkaPilot__Kafka__BootstrapServers"] = _kafka.GetBootstrapAddress(),
            ["KafkaPilot__Database__ConnectionString"] = _postgres.GetConnectionString(),
            ["KafkaPilot__Messages__AllowedTopics"] = "events,secrets,events-dlq",
        };
        foreach (var (key, value) in extra ?? [])
        {
            env[key] = value;
        }

        var client = await McpClient.CreateAsync(new StdioClientTransport(new()
        {
            Command = "dotnet",
            Arguments = [Path.Combine(AppContext.BaseDirectory, "KafkaPilot.McpServer.dll")],
            EnvironmentVariables = env,
        }));
        if (extra is not null)
        {
            _extraClients.Add(client);
        }

        return client;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var extra in _extraClients)
        {
            await extra.DisposeAsync();
        }

        if (Client is not null)
        {
            await Client.DisposeAsync();
        }

        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

[Collection(ServerCollection.Name)]
public class ToolTests(ServerFixture server)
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
            ["analyze_consumer_lag", "analyze_consumer_performance", "analyze_message_failures", "analyze_processing_bottlenecks", "analyze_rebalance_events",
             "audit_topic_durability", "check_replay_readiness", "describe_cluster", "describe_consumer_group", "describe_topic",
             "generate_incident_report", "get_approval_status", "get_broker_details", "get_cluster_health", "get_cluster_metrics", "get_consumer_assignments",
             "get_consumer_lag_history", "get_consumer_offsets", "get_dead_letter_messages", "get_message_metadata", "get_partition_details",
             "get_partition_distribution", "get_topic_configuration", "inspect_messages", "list_brokers", "list_consumer_groups", "list_topics",
             "run_cluster_diagnostics", "run_consumer_group_diagnostics", "run_partition_diagnostics", "run_topic_diagnostics", "search_messages"],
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
            ("get_cluster_metrics", []), ("get_partition_distribution", []), ("audit_topic_durability", [("topic", "events")]),
            ("get_partition_details", [("topic", "events"), ("partition", 0)]), ("get_consumer_assignments", [("groupId", "workers")]),
            ("get_consumer_offsets", [("groupId", "workers")]), ("run_topic_diagnostics", [("topic", "events")]),
            ("analyze_processing_bottlenecks", [("groupId", "workers")]), ("check_replay_readiness", [("groupId", "workers")]),
            ("inspect_messages", [("topic", "events"), ("partition", 0)]), ("search_messages", [("topic", "events"), ("query", "no-match")]),
            ("get_dead_letter_messages", [("topic", "events-dlq")]), ("analyze_message_failures", [("topic", "events-dlq")]),
            ("get_message_metadata", [("topic", "events"), ("partition", 0), ("offset", 1)]),
        })
        {
            Assert.True((await Call(tool, arguments)).IsError != true, tool);
        }

        var (offsetsAfter, groupsAfter) = Snapshot();
        Assert.Equal(offsetsBefore, offsetsAfter);
        Assert.Equal(groupsBefore, groupsAfter);
        Assert.DoesNotContain(groupsAfter, g => g.StartsWith("kafkapilot-inspector/")); // reading messages never creates a group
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
    public async Task Partition_and_durability_tools_report_real_broker_facts()
    {
        var partition = (await Call("get_partition_details", ("topic", "events"), ("partition", 0))).StructuredContent!.Value;
        Assert.Equal((0L, 5L, 5L), (partition.GetProperty("logStartOffset").GetInt64(), partition.GetProperty("endOffset").GetInt64(), partition.GetProperty("retainedOffsets").GetInt64()));
        Assert.True(partition.GetProperty("leaderIsPreferred").GetBoolean());

        // The test broker is a single node, so the topic really has replication factor 1.
        var audit = (await Call("audit_topic_durability", ("topic", "events"))).StructuredContent!.Value;
        Assert.Contains(audit.GetProperty("flags").EnumerateArray(), f => f.GetProperty("check").GetString() == "replication" && f.GetProperty("severity").GetString() == "Critical");

        var distribution = (await Call("get_partition_distribution")).StructuredContent!.Value;
        Assert.Equal(1, distribution.GetProperty("brokers").GetArrayLength());

        var broker = (await Call("get_broker_details", ("brokerId", distribution.GetProperty("brokers")[0].GetProperty("brokerId").GetInt32()))).StructuredContent!.Value;
        Assert.True(broker.GetProperty("inMembership").GetBoolean());
        Assert.Contains("events", broker.GetProperty("topics").EnumerateArray().Select(t => t.GetString()));
    }

    [Fact]
    public async Task Group_tools_return_assignments_offsets_and_scoped_findings()
    {
        var assignments = (await Call("get_consumer_assignments", ("groupId", "workers"))).StructuredContent!.Value;
        Assert.Equal(0, assignments.GetProperty("members").GetArrayLength());

        var offsets = (await Call("get_consumer_offsets", ("groupId", "workers"))).StructuredContent!.Value;
        Assert.Equal(3, offsets.GetProperty("partitions")[0].GetProperty("lag").GetInt64());

        // Rebalance history needs application metrics, which this server has none of: a gap, never "no rebalances".
        var rebalances = (await Call("analyze_rebalance_events", ("groupId", "workers"))).StructuredContent!.Value;
        Assert.Empty(rebalances.GetProperty("findings").EnumerateArray());
        Assert.Contains(rebalances.GetProperty("evidenceGaps").EnumerateArray(), g => g.GetString()!.Contains("Application metrics are not configured"));
    }

    [Theory]
    [InlineData("get_broker_details", "brokerId", 9999, "Broker '9999' was not found")]
    [InlineData("get_partition_details", "topic", "events", "was not found")]
    public async Task New_tools_reject_unknown_ids_clearly(string tool, string name, object value, string expected)
    {
        var arguments = tool == "get_partition_details" ? new (string, object?)[] { (name, value), ("partition", 99) } : [(name, value)];
        var result = await Call(tool, arguments);

        Assert.True(result.IsError);
        Assert.Contains(expected, Text(result));
    }

    [Fact]
    public async Task Topic_diagnostics_run_on_a_real_topic_and_not_found_is_reported()
    {
        var ok = await Call("run_topic_diagnostics", ("topic", "events"));
        Assert.True(ok.IsError != true, Text(ok));
        Assert.Empty(ok.StructuredContent!.Value.GetProperty("findings").EnumerateArray());

        var missing = await Call("run_partition_diagnostics", ("topic", "events"), ("partition", 5));
        Assert.True(missing.IsError);
        Assert.Contains("was not found", Text(missing));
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

    // Resources

    private async Task<string> ReadAsync(string uri)
    {
        var result = await server.Client.ReadResourceAsync(new Uri(uri), cancellationToken: Ct);
        return Assert.IsType<TextResourceContents>(Assert.Single(result.Contents)).Text;
    }

    [Fact]
    public async Task Lists_the_eight_resources()
    {
        var resources = await server.Client.ListResourcesAsync(cancellationToken: Ct);

        Assert.Equal(
            ["kafkapilot://cluster/health", "kafkapilot://cluster/metadata", "kafkapilot://clusters", "kafkapilot://consumer-groups",
             "kafkapilot://diagnostics/latest", "kafkapilot://docs/kafka-operations", "kafkapilot://rules", "kafkapilot://topics"],
            resources.Select(r => r.Uri).Order());
    }

    [Fact]
    public async Task Cluster_resources_describe_the_real_cluster_and_never_leak_credentials()
    {
        using var clusters = JsonDocument.Parse(await ReadAsync("kafkapilot://clusters"));
        var cluster = clusters.RootElement[0];
        Assert.True(cluster.GetProperty("lagHistory").GetBoolean());
        Assert.False(cluster.GetProperty("applicationMetrics").GetBoolean());
        Assert.DoesNotContain("Password", cluster.GetRawText());

        using var health = JsonDocument.Parse(await ReadAsync("kafkapilot://cluster/health"));
        Assert.Equal("Healthy", health.RootElement.GetProperty("status").GetString());

        using var topics = JsonDocument.Parse(await ReadAsync("kafkapilot://topics"));
        Assert.Contains(topics.RootElement.EnumerateArray(), t => t.GetProperty("name").GetString() == "events");

        using var groups = JsonDocument.Parse(await ReadAsync("kafkapilot://consumer-groups"));
        Assert.Contains(groups.RootElement.GetProperty("groups").EnumerateArray(), g => g.GetProperty("groupId").GetString() == "workers");

        using var metadata = JsonDocument.Parse(await ReadAsync("kafkapilot://cluster/metadata"));
        Assert.Equal(1, metadata.RootElement.GetProperty("brokers").GetArrayLength());
    }

    [Fact]
    public async Task Rules_and_operations_documents_are_served_with_current_thresholds()
    {
        var rules = await ReadAsync("kafkapilot://rules");
        Assert.Contains("ConsumerGroupInactive", rules);
        Assert.Contains("Thresholds in effect", rules);
        Assert.Contains("\"imbalanceRatio\": 3", rules);

        var operations = await ReadAsync("kafkapilot://docs/kafka-operations");
        Assert.Contains("A partition with no committed offset has **unknown** lag", operations);
    }

    [Fact]
    public async Task Latest_diagnostics_lists_saved_runs()
    {
        await Call("generate_incident_report", ("groupId", "workers"));

        using var latest = JsonDocument.Parse(await ReadAsync("kafkapilot://diagnostics/latest"));

        var run = latest.RootElement.GetProperty("runs")[0];
        Assert.Equal("workers", run.GetProperty("scopeName").GetString());
        Assert.Contains("ConsumerGroupInactive", run.GetProperty("ruleIds").EnumerateArray().Select(r => r.GetString()));
    }

    // Prompts

    private static readonly Dictionary<string, Dictionary<string, object?>> PromptArguments = new()
    {
        ["investigate_consumer_lag"] = new() { ["groupId"] = "workers" },
        ["investigate_cluster_health"] = new(),
        ["investigate_partition_imbalance"] = new() { ["groupId"] = "workers" },
        ["investigate_message_failures"] = new() { ["groupId"] = "workers" },
        ["investigate_consumer_rebalances"] = new() { ["groupId"] = "workers" },
        ["review_topic_durability"] = new() { ["topic"] = "events" },
        ["prepare_kafka_incident_report"] = new() { ["groupId"] = "workers" },
    };

    [Fact]
    public async Task Lists_the_seven_prompts()
    {
        var prompts = await server.Client.ListPromptsAsync(cancellationToken: Ct);

        Assert.Equal(PromptArguments.Keys.Order(), prompts.Select(p => p.Name).Order());
    }

    [Fact]
    public async Task Every_prompt_renders_with_its_arguments_and_only_names_real_tools()
    {
        var tools = (await server.Client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToHashSet();

        foreach (var (name, arguments) in PromptArguments)
        {
            var result = await server.Client.GetPromptAsync(name, arguments, cancellationToken: Ct);
            var text = string.Concat(result.Messages.Select(m => Assert.IsType<TextContentBlock>(m.Content).Text));

            Assert.Contains(arguments.Values.FirstOrDefault()?.ToString() ?? "cluster", text);
            Assert.Contains("Do not estimate", text);
            var mentioned = System.Text.RegularExpressions.Regex.Matches(text, "`([a-z_]+)`").Select(m => m.Groups[1].Value).ToList();
            Assert.NotEmpty(mentioned);
            Assert.All(mentioned, tool => Assert.True(tools.Contains(tool), $"prompt {name} names unknown tool {tool}"));
        }
    }

    [Fact]
    public async Task Prompt_arguments_are_required_when_the_prompt_needs_them()
    {
        var prompts = await server.Client.ListPromptsAsync(cancellationToken: Ct);

        var lag = prompts.Single(p => p.Name == "investigate_consumer_lag").ProtocolPrompt.Arguments!;
        Assert.True(lag.Single(a => a.Name == "groupId").Required);
        Assert.NotEqual(true, lag.Single(a => a.Name == "minutes").Required);
    }

    // Authorization and audit

    private static async Task<List<(string Tool, string Outcome, string Arguments)>> AuditRowsAsync(string connectionString, string tool)
    {
        await using var db = new HistoryDbContext(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql(connectionString).Options);
        return (await db.AuditLogs.AsNoTracking().Where(a => a.Tool == tool).OrderBy(a => a.Id).ToListAsync(Ct))
            .Select(a => (a.Tool, a.Outcome, a.ArgumentsJson)).ToList();
    }

    [Fact]
    public async Task Disabled_categories_are_hidden_from_the_listing_and_refused_when_called_anyway()
    {
        var readOnly = await server.StartClientAsync(new() { ["KafkaPilot__Authorization__Categories"] = "Read" });

        var tools = (await readOnly.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        Assert.Contains("list_topics", tools);
        Assert.DoesNotContain("run_cluster_diagnostics", tools);
        Assert.DoesNotContain("generate_incident_report", tools);

        var refused = await readOnly.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);
        Assert.True(refused.IsError);
        Assert.Contains("needs the Diagnostics category", string.Concat(refused.Content.OfType<TextContentBlock>().Select(c => c.Text)));

        var allowed = await readOnly.CallToolAsync("list_topics", new Dictionary<string, object?>(), cancellationToken: Ct);
        Assert.True(allowed.IsError != true);
    }

    [Fact]
    public async Task Individually_denied_tools_are_hidden_and_refused()
    {
        var client = await server.StartClientAsync(new() { ["KafkaPilot__Authorization__DeniedTools"] = "list_topics, describe_cluster" });

        var tools = (await client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        Assert.DoesNotContain("list_topics", tools);
        Assert.DoesNotContain("describe_cluster", tools);
        Assert.Contains("list_brokers", tools);

        var refused = await client.CallToolAsync("describe_cluster", new Dictionary<string, object?>(), cancellationToken: Ct);
        Assert.True(refused.IsError);
        Assert.Contains("DeniedTools", string.Concat(refused.Content.OfType<TextContentBlock>().Select(c => c.Text)));
    }

    [Fact]
    public async Task Every_listed_tool_has_a_policy_category_and_none_is_a_write_tool()
    {
        var tools = await server.Client.ListToolsAsync(cancellationToken: Ct);

        Assert.All(tools, t => Assert.NotNull(ToolPolicy.CategoryOf(t.Name)));
        Assert.DoesNotContain(tools, t => ToolPolicy.CategoryOf(t.Name) is ToolCategory.Write or ToolCategory.Destructive);
    }

    [Fact]
    public async Task Allowed_and_denied_calls_are_audited_with_their_arguments()
    {
        await Call("describe_topic", ("topic", "events"));
        var restricted = await server.StartClientAsync(new() { ["KafkaPilot__Authorization__Categories"] = "Read" });
        await restricted.CallToolAsync("run_cluster_diagnostics", new Dictionary<string, object?>(), cancellationToken: Ct);
        await Task.Delay(500, Ct); // the audit write is awaited by the server, this only allows for process scheduling

        var describe = await AuditRowsAsync(server.ConnectionString, "describe_topic");
        var denied = await AuditRowsAsync(server.ConnectionString, "run_cluster_diagnostics");

        Assert.Contains(describe, r => r.Outcome == "ok" && JsonDocument.Parse(r.Arguments).RootElement.GetProperty("topic").GetString() == "events");
        Assert.Contains(denied, r => r.Outcome == "denied");
    }

    [Fact]
    public async Task An_unknown_tool_category_is_a_startup_error_not_a_silent_default()
    {
        var failing = server.StartClientAsync(new() { ["KafkaPilot__Authorization__Categories"] = "Read,Admin" });

        await Assert.ThrowsAnyAsync<Exception>(async () => await failing);
    }

    // Message tools

    private static string AllText(CallToolResult result) => result.StructuredContent?.GetRawText() ?? string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));

    [Fact]
    public async Task Inspect_reads_the_latest_records_and_marks_content_untrusted()
    {
        var result = await Call("inspect_messages", ("topic", "events"), ("partition", 0), ("limit", 3));

        Assert.True(result.IsError != true, Text(result));
        var batch = result.StructuredContent!.Value;
        Assert.Equal(["2", "3", "4"], batch.GetProperty("messages").EnumerateArray().Select(m => m.GetProperty("value").GetString()));
        Assert.Contains("untrusted", batch.GetProperty("notice").GetString());
        Assert.Equal(5, batch.GetProperty("endOffset").GetInt64());
    }

    [Fact]
    public async Task Inspect_from_a_given_offset_and_earliest_work_and_bad_offsets_are_refused()
    {
        var earliest = (await Call("inspect_messages", ("topic", "events"), ("partition", 0), ("from", "Earliest"), ("limit", 2))).StructuredContent!.Value;
        Assert.Equal(["0", "1"], earliest.GetProperty("messages").EnumerateArray().Select(m => m.GetProperty("value").GetString()));

        var offset = (await Call("inspect_messages", ("topic", "events"), ("partition", 0), ("from", "Offset"), ("offset", 3), ("limit", 5))).StructuredContent!.Value;
        Assert.Equal(["3", "4"], offset.GetProperty("messages").EnumerateArray().Select(m => m.GetProperty("value").GetString()));

        var outside = await Call("inspect_messages", ("topic", "events"), ("partition", 0), ("from", "Offset"), ("offset", 99));
        Assert.True(outside.IsError);
        Assert.Contains("within [0, 5)", Text(outside));
    }

    [Fact]
    public async Task Sensitive_content_never_leaves_the_server()
    {
        var result = await Call("inspect_messages", ("topic", "secrets"), ("partition", 0), ("from", "Earliest"), ("limit", 5));

        var text = AllText(result);
        foreach (var secret in new[] { "hunter2", "alice@example.com", "4111", "abc123secret", "abc.def.ghi" })
        {
            Assert.DoesNotContain(secret, text);
        }

        Assert.Contains("[REDACTED", text);
        Assert.Contains("ordinary event number three", text);   // harmless content is kept
        Assert.Contains("[binary data, 3 bytes]", text);
        var first = result.StructuredContent!.Value.GetProperty("messages")[0];
        Assert.True(first.GetProperty("redactions").GetInt32() >= 3);
    }

    [Fact]
    public async Task Search_finds_harmless_text_but_cannot_be_used_to_probe_redacted_values()
    {
        var found = (await Call("search_messages", ("topic", "secrets"), ("query", "ordinary event"))).StructuredContent!.Value;
        Assert.Single(found.GetProperty("matches").EnumerateArray());
        Assert.Contains("most recent", found.GetProperty("coverage").GetString());

        // The password is only in the redacted original: searching for it must find nothing.
        var probe = (await Call("search_messages", ("topic", "secrets"), ("query", "hunter2"))).StructuredContent!.Value;
        Assert.Empty(probe.GetProperty("matches").EnumerateArray());
        Assert.Equal(5, probe.GetProperty("scanned").GetInt32());
    }

    [Fact]
    public async Task Search_arguments_are_withheld_from_the_audit_trail()
    {
        await Call("search_messages", ("topic", "secrets"), ("query", "supersecretquery"));

        var rows = await AuditRowsAsync(server.ConnectionString, "search_messages");

        Assert.NotEmpty(rows);
        Assert.All(rows, r => Assert.DoesNotContain("supersecretquery", r.Arguments));
        Assert.Contains(rows, r => r.Arguments.Contains("[withheld, 16 characters]"));
    }

    [Fact]
    public async Task Dead_letter_tools_show_error_types_without_exposing_credentials_in_headers()
    {
        var letters = await Call("get_dead_letter_messages", ("topic", "events-dlq"), ("limit", 3));
        Assert.True(letters.IsError != true, Text(letters));
        var text = AllText(letters);
        Assert.DoesNotContain("dlq-secret", text);
        Assert.Contains("error-type", text);
        Assert.Equal(3, letters.StructuredContent!.Value.GetProperty("messages").GetArrayLength());

        var analysis = (await Call("analyze_message_failures", ("topic", "events-dlq"))).StructuredContent!.Value;
        var byType = analysis.GetProperty("byErrorType");
        Assert.Equal(3, byType.GetProperty("TimeoutException").GetInt32());
        Assert.Equal(1, byType.GetProperty("InvalidOperationException").GetInt32());
        Assert.Equal(1, byType.GetProperty("(no error-type header)").GetInt32());
        Assert.Equal(5, analysis.GetProperty("scanned").GetInt32());
        Assert.Equal(5, analysis.GetProperty("last60Minutes").GetInt32());
        Assert.DoesNotContain("\"id\"", analysis.GetRawText());  // counts only, never content
    }

    [Fact]
    public async Task Message_metadata_never_includes_content()
    {
        var result = await Call("get_message_metadata", ("topic", "secrets"), ("partition", 0), ("offset", 0));

        var metadata = result.StructuredContent!.Value;
        Assert.True(metadata.GetProperty("valueSizeBytes").GetInt32() > 50);
        Assert.False(metadata.TryGetProperty("value", out _));
        Assert.DoesNotContain("hunter2", AllText(result));
    }

    [Fact]
    public async Task Topics_outside_the_allow_list_are_refused_without_confirming_they_exist()
    {
        var existing = await Call("inspect_messages", ("topic", "not-allowed"), ("partition", 0));
        var missing = await Call("inspect_messages", ("topic", "no-such-topic"), ("partition", 0));

        Assert.True(existing.IsError);
        Assert.Contains("AllowedTopics", Text(existing));
        Assert.Equal(Text(existing).Replace("not-allowed", "X"), Text(missing).Replace("no-such-topic", "X"));
    }

    [Fact]
    public async Task With_no_allow_list_nothing_is_readable_and_internal_topics_stay_closed_even_with_a_wildcard()
    {
        var none = await server.StartClientAsync(new() { ["KafkaPilot__Messages__AllowedTopics"] = "" });
        var refused = await none.CallToolAsync("inspect_messages", new Dictionary<string, object?> { ["topic"] = "events", ["partition"] = 0 }, cancellationToken: Ct);
        Assert.True(refused.IsError);

        var wildcard = await server.StartClientAsync(new() { ["KafkaPilot__Messages__AllowedTopics"] = "*" });
        var internalTopic = await wildcard.CallToolAsync("inspect_messages", new Dictionary<string, object?> { ["topic"] = "__consumer_offsets", ["partition"] = 0 }, cancellationToken: Ct);
        Assert.True(internalTopic.IsError);
        var normal = await wildcard.CallToolAsync("inspect_messages", new Dictionary<string, object?> { ["topic"] = "not-allowed", ["partition"] = 0 }, cancellationToken: Ct);
        Assert.True(normal.IsError != true);
    }

    [Theory]
    [InlineData("inspect_messages", "limit", 21, "limit must be between 1 and 20")]
    [InlineData("inspect_messages", "limit", 0, "limit must be between 1 and 20")]
    [InlineData("search_messages", "scan", 5000, "scan must be between 1 and 1000")]
    [InlineData("search_messages", "query", "x", "query must be 2 to 100 characters")]
    public async Task Bounds_are_enforced(string tool, string name, object value, string expected)
    {
        var arguments = new Dictionary<string, object?> { ["topic"] = "events", ["partition"] = 0, [name] = value };
        if (tool == "search_messages")
        {
            arguments.TryAdd("query", "ab");
        }

        var result = await server.Client.CallToolAsync(tool, arguments, cancellationToken: Ct);

        Assert.True(result.IsError);
        Assert.Contains(expected, Text(result));
    }
}
