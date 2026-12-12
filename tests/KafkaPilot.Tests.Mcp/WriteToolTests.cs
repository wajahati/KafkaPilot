using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Xunit;

namespace KafkaPilot.Tests.Mcp;

/// <summary>
/// Write operations against a real broker. The approver is simulated by deciding the request in the database, which is
/// exactly what the Api's approval endpoint does; no MCP tool can do it.
/// </summary>
[Collection(ServerCollection.Name)]
public class WriteToolTests(ServerFixture server)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly Dictionary<string, string?> WriteEnv = new()
    {
        ["KafkaPilot__Authorization__Categories"] = "Read,Diagnostics,Messages,Write,Destructive",
        ["KafkaPilot__Writes__AllowedTopics"] = "kp-*",
        ["KafkaPilot__Messages__AllowedTopics"] = "events,secrets,events-dlq,kp-*",
    };

    private sealed class DbFactory(string connectionString) : IDbContextFactory<HistoryDbContext>
    {
        public HistoryDbContext CreateDbContext() => new(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql(connectionString).Options);
    }

    private ApprovalStore Approvals => new(new DbFactory(server.ConnectionString));

    private static string Unique(string prefix = "kp") => $"{prefix}-{Guid.NewGuid():N}"[..20];

    private Task<McpClient> Client() => server.SharedClientAsync("write", WriteEnv);

    private static async Task<CallToolResult> Call(McpClient client, string tool, Dictionary<string, object?> arguments) =>
        await client.CallToolAsync(tool, arguments, cancellationToken: Ct);

    private static string Text(CallToolResult result) => result.StructuredContent?.GetRawText() ?? string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));

    private static JsonElement Ok(CallToolResult result)
    {
        Assert.True(result.IsError != true, Text(result));
        return result.StructuredContent!.Value;
    }

    private async Task ApproveAsync(string approvalId, string approver = "carol") =>
        Assert.True((await Approvals.DecideAsync(Guid.Parse(approvalId), true, approver, DateTimeOffset.UtcNow, Ct)).Ok);

    /// <summary>Request, approve and execute: the whole legitimate flow.</summary>
    private async Task<JsonElement> FlowAsync(McpClient client, string tool, Dictionary<string, object?> arguments)
    {
        var request = Ok(await Call(client, tool, arguments));
        Assert.Equal("ApprovalRequired", request.GetProperty("status").GetString());
        var id = request.GetProperty("approvalId").GetString()!;
        await ApproveAsync(id);
        return Ok(await Call(client, tool, new(arguments) { ["approvalId"] = id }));
    }

    /// <summary>Kafka metadata is eventually consistent: a topic just created or resized can be briefly invisible or out of date.</summary>
    private static async Task<T> Eventually<T>(Func<Task<T>> read, Func<T, bool> done)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var value = await read();
                if (done(value) || attempt >= 20)
                {
                    return value;
                }
            }
            catch when (attempt < 20)
            {
            }

            await Task.Delay(500, Ct);
        }
    }

    private async Task<List<string>> TopicsAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = server.BootstrapServers }).Build();
        return admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics.Select(t => t.Topic).ToList();
    }

    [Fact]
    public async Task Write_tools_are_hidden_and_refused_unless_their_category_is_enabled()
    {
        var names = (await server.Client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        Assert.DoesNotContain(names, n => n is "create_topic" or "produce_message" or "increase_partitions" or "alter_topic_config" or "reset_consumer_offsets" or "delete_topic");

        var refused = await Call(server.Client, "create_topic", new() { ["name"] = "kp-never" });
        Assert.True(refused.IsError);
        Assert.Contains("needs the Write category", Text(refused));

        var writeOnly = await server.SharedClientAsync("write-only", new() { ["KafkaPilot__Authorization__Categories"] = "Read,Write", ["KafkaPilot__Writes__AllowedTopics"] = "kp-*" });
        var tools = (await writeOnly.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
        Assert.Contains("create_topic", tools);
        Assert.DoesNotContain("delete_topic", tools);      // Destructive is a separate switch
        Assert.True((await Call(writeOnly, "delete_topic", new() { ["topic"] = "kp-x", ["confirmTopicName"] = "kp-x" })).IsError);
    }

    [Fact]
    public async Task A_topic_is_created_only_after_a_human_approves_and_the_approval_works_once()
    {
        var client = await Client();
        var topic = Unique();
        var arguments = new Dictionary<string, object?> { ["name"] = topic, ["partitions"] = 2, ["replicationFactor"] = 1, ["configs"] = new Dictionary<string, string> { ["retention.ms"] = "60000" } };

        var request = Ok(await Call(client, "create_topic", arguments));
        var id = request.GetProperty("approvalId").GetString()!;
        Assert.Equal("ApprovalRequired", request.GetProperty("status").GetString());
        Assert.Contains($"Create topic '{topic}' with 2 partition(s)", request.GetProperty("summary").GetString());
        Assert.DoesNotContain(topic, await TopicsAsync());                         // nothing changed yet

        Assert.Equal("Pending", Ok(await Call(client, "get_approval_status", new() { ["approvalId"] = id })).GetProperty("status").GetString());
        var early = await Call(client, "create_topic", new(arguments) { ["approvalId"] = id });
        Assert.True(early.IsError);
        Assert.Contains("not been approved yet", Text(early));
        Assert.DoesNotContain(topic, await TopicsAsync());                         // an unapproved id does not run it

        await ApproveAsync(id);
        var done = Ok(await Call(client, "create_topic", new(arguments) { ["approvalId"] = id }));
        Assert.Equal("Executed", done.GetProperty("status").GetString());
        Assert.Contains(topic, await TopicsAsync());

        var again = await Call(client, "create_topic", new(arguments) { ["approvalId"] = id });
        Assert.True(again.IsError);
        Assert.Contains("already been used", Text(again));
        Assert.Equal("Executed", Ok(await Call(client, "get_approval_status", new() { ["approvalId"] = id })).GetProperty("status").GetString());
    }

    [Fact]
    public async Task An_approval_cannot_be_used_for_a_different_request()
    {
        var client = await Client();
        var approved = Unique();
        var other = Unique();
        var request = Ok(await Call(client, "create_topic", new() { ["name"] = approved, ["partitions"] = 1, ["replicationFactor"] = 1 }));
        var id = request.GetProperty("approvalId").GetString()!;
        await ApproveAsync(id);

        var hijack = await Call(client, "create_topic", new() { ["name"] = other, ["partitions"] = 1, ["replicationFactor"] = 1, ["approvalId"] = id });

        Assert.True(hijack.IsError);
        Assert.Contains("parameters differ", Text(hijack));
        var topics = await TopicsAsync();
        Assert.DoesNotContain(other, topics);
        Assert.DoesNotContain(approved, topics);
        // the genuine request is still intact
        Ok(await Call(client, "create_topic", new() { ["name"] = approved, ["partitions"] = 1, ["replicationFactor"] = 1, ["approvalId"] = id }));
        Assert.Contains(approved, await TopicsAsync());
    }

    [Fact]
    public async Task A_garbled_or_unknown_approval_id_runs_nothing()
    {
        var client = await Client();
        var topic = Unique();
        var arguments = new Dictionary<string, object?> { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 };

        Assert.Contains("approvalId must be", Text(await Call(client, "create_topic", new(arguments) { ["approvalId"] = "not-a-guid" })));
        Assert.Contains("No such approval", Text(await Call(client, "create_topic", new(arguments) { ["approvalId"] = Guid.NewGuid().ToString() })));
        Assert.DoesNotContain(topic, await TopicsAsync());
    }

    [Fact]
    public async Task Topics_outside_the_write_allow_list_never_even_create_a_request()
    {
        var client = await Client();
        var before = (await Approvals.ListAsync("local", null, 1000, Ct)).Count;

        var refused = await Call(client, "create_topic", new() { ["name"] = "orders-prod", ["partitions"] = 1, ["replicationFactor"] = 1 });
        var internalTopic = await Call(client, "delete_topic", new() { ["topic"] = "__consumer_offsets", ["confirmTopicName"] = "__consumer_offsets" });

        Assert.True(refused.IsError);
        Assert.Contains("not enabled for writes", Text(refused));
        Assert.True(internalTopic.IsError);
        Assert.Equal(before, (await Approvals.ListAsync("local", null, 1000, Ct)).Count);
    }

    [Theory]
    [InlineData("create_topic", "partitions", 1000, "partitions must be between 1 and 64")]
    [InlineData("create_topic", "replicationFactor", 3, "between 1 and the number of brokers (1)")]
    public async Task Create_limits_are_enforced_before_any_request_is_recorded(string tool, string name, object value, string expected)
    {
        var arguments = new Dictionary<string, object?> { ["name"] = Unique(), ["partitions"] = 1, ["replicationFactor"] = 1, [name] = value };

        var result = await Call(await Client(), tool, arguments);

        Assert.True(result.IsError);
        Assert.Contains(expected, Text(result));
    }

    [Fact]
    public async Task Only_allowed_config_keys_can_be_set()
    {
        var client = await Client();

        var refused = await Call(client, "alter_topic_config", new() { ["topic"] = Unique(), ["changes"] = new Dictionary<string, string> { ["cleanup.policy"] = "compact" } });
        var unclean = await Call(client, "create_topic", new() { ["name"] = Unique(), ["partitions"] = 1, ["replicationFactor"] = 1, ["configs"] = new Dictionary<string, string> { ["unclean.leader.election.enable"] = "true" } });

        Assert.Contains("Config key 'cleanup.policy' is not allowed", Text(refused));
        Assert.Contains("Config key 'unclean.leader.election.enable' is not allowed", Text(unclean));
    }

    [Fact]
    public async Task Config_changes_show_the_old_and_new_value_and_apply_after_approval()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1, ["configs"] = new Dictionary<string, string> { ["retention.ms"] = "60000" } });
        var changes = new Dictionary<string, string> { ["retention.ms"] = "120000" };

        var request = Ok(await Call(client, "alter_topic_config", new() { ["topic"] = topic, ["changes"] = changes }));
        Assert.Contains("retention.ms 60000 -> 120000", request.GetProperty("summary").GetString());
        await ApproveAsync(request.GetProperty("approvalId").GetString()!);
        Ok(await Call(client, "alter_topic_config", new() { ["topic"] = topic, ["changes"] = changes, ["approvalId"] = request.GetProperty("approvalId").GetString() }));

        var config = await Eventually(async () => Ok(await Call(client, "get_topic_configuration", new() { ["topic"] = topic })), c => c.GetProperty("retention.ms").GetString() == "120000");
        Assert.Equal("120000", config.GetProperty("retention.ms").GetString());
    }

    [Fact]
    public async Task A_record_is_produced_after_approval_and_readable_and_its_value_stays_out_of_the_audit_trail()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });

        var done = await FlowAsync(client, "produce_message", new() { ["topic"] = topic, ["value"] = "hello-approved-world", ["key"] = "k1" });

        Assert.Contains($"{topic}[0] at offset 0", done.GetProperty("result").GetString());
        var read = Ok(await Call(client, "inspect_messages", new() { ["topic"] = topic, ["partition"] = 0 }));
        Assert.Equal("hello-approved-world", read.GetProperty("messages")[0].GetProperty("value").GetString());
        await using var db = new DbFactory(server.ConnectionString).CreateDbContext();
        var rows = await db.AuditLogs.AsNoTracking().Where(a => a.Tool == "produce_message").ToListAsync(Ct);
        Assert.NotEmpty(rows);
        Assert.All(rows, r => Assert.DoesNotContain("hello-approved-world", r.ArgumentsJson));
    }

    [Fact]
    public async Task Oversized_values_and_bad_partitions_are_refused()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });

        var big = await Call(client, "produce_message", new() { ["topic"] = topic, ["value"] = new string('x', 70_000) });
        var badPartition = await Call(client, "produce_message", new() { ["topic"] = topic, ["value"] = "v", ["partition"] = 5 });

        Assert.Contains("value must be 1 to 65536 bytes", Text(big));
        Assert.Contains("partition must be between 0 and 0", Text(badPartition));
    }

    [Fact]
    public async Task Partitions_can_be_raised_after_approval_but_never_lowered()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 2, ["replicationFactor"] = 1 });

        var request = Ok(await Call(client, "increase_partitions", new() { ["topic"] = topic, ["totalPartitions"] = 4 }));
        Assert.Contains("cannot be undone", request.GetProperty("summary").GetString());
        await ApproveAsync(request.GetProperty("approvalId").GetString()!);
        Ok(await Call(client, "increase_partitions", new() { ["topic"] = topic, ["totalPartitions"] = 4, ["approvalId"] = request.GetProperty("approvalId").GetString() }));
        var described = await Eventually(async () => Ok(await Call(client, "describe_topic", new() { ["topic"] = topic })), t => t.GetProperty("partitions").GetArrayLength() == 4);
        Assert.Equal(4, described.GetProperty("partitions").GetArrayLength());

        var lower = await Call(client, "increase_partitions", new() { ["topic"] = topic, ["totalPartitions"] = 3 });
        Assert.Contains("must be above the current 4", Text(lower));
    }

    [Fact]
    public async Task Offsets_are_reset_only_for_inactive_groups_and_the_plan_shows_what_will_be_skipped_or_replayed()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });
        using (var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = server.BootstrapServers }).Build())
        {
            for (var i = 0; i < 5; i++)
            {
                await producer.ProduceAsync(topic, new Message<Null, string> { Value = $"{i}" }, Ct);
            }
        }

        var group = Unique("kp-grp");
        using (var committer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = server.BootstrapServers, GroupId = group, EnableAutoCommit = false }).Build())
        {
            committer.Commit([new TopicPartitionOffset(topic, 0, 3)]);
        }

        var request = Ok(await Call(client, "reset_consumer_offsets", new() { ["groupId"] = group, ["topic"] = topic, ["to"] = "Earliest" }));
        Assert.Contains("[0] 3 -> 0 (replays 3)", request.GetProperty("summary").GetString());
        await ApproveAsync(request.GetProperty("approvalId").GetString()!);
        Ok(await Call(client, "reset_consumer_offsets", new() { ["groupId"] = group, ["topic"] = topic, ["to"] = "Earliest", ["approvalId"] = request.GetProperty("approvalId").GetString() }));
        Assert.Equal(0, Ok(await Call(client, "get_consumer_offsets", new() { ["groupId"] = group })).GetProperty("partitions")[0].GetProperty("offsets").GetProperty("committed").GetInt64());

        var latest = Ok(await Call(client, "reset_consumer_offsets", new() { ["groupId"] = group, ["topic"] = topic, ["to"] = "Latest" }));
        Assert.Contains("[0] 0 -> 5 (skips 5)", latest.GetProperty("summary").GetString());

        // A group with live members cannot be moved.
        var active = Unique("kp-act");
        using var member = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = server.BootstrapServers, GroupId = active, AutoOffsetReset = AutoOffsetReset.Earliest }).Build();
        member.Subscribe(topic);
        for (var i = 0; i < 100 && member.Assignment.Count == 0; i++)
        {
            member.Consume(TimeSpan.FromMilliseconds(200));
        }

        var refused = await Call(client, "reset_consumer_offsets", new() { ["groupId"] = active, ["topic"] = topic, ["to"] = "Earliest" });
        Assert.True(refused.IsError);
        Assert.Contains("Stop its consumers first", Text(refused));
        member.Close();
    }

    [Fact]
    public async Task Resetting_to_an_offset_outside_the_partition_is_refused()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });
        var group = Unique("kp-grp");
        using (var committer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = server.BootstrapServers, GroupId = group, EnableAutoCommit = false }).Build())
        {
            committer.Commit([new TopicPartitionOffset(topic, 0, 0)]);
        }

        var result = await Call(client, "reset_consumer_offsets", new() { ["groupId"] = group, ["topic"] = topic, ["to"] = "Offset", ["partition"] = 0, ["offset"] = 999 });

        Assert.True(result.IsError);
        Assert.Contains("outside partition 0", Text(result));
    }

    [Fact]
    public async Task Deleting_needs_the_exact_name_repeated_and_approval_and_says_what_will_be_lost()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });
        await FlowAsync(client, "produce_message", new() { ["topic"] = topic, ["value"] = "important" });

        var mismatch = await Call(client, "delete_topic", new() { ["topic"] = topic, ["confirmTopicName"] = "something-else" });
        Assert.Contains("confirmTopicName must equal the topic name", Text(mismatch));

        var request = Ok(await Call(client, "delete_topic", new() { ["topic"] = topic, ["confirmTopicName"] = topic }));
        Assert.Contains("about 1 retained record(s)", request.GetProperty("summary").GetString());
        Assert.Contains(topic, await TopicsAsync());                                   // still there until approved

        await ApproveAsync(request.GetProperty("approvalId").GetString()!);
        Ok(await Call(client, "delete_topic", new() { ["topic"] = topic, ["confirmTopicName"] = topic, ["approvalId"] = request.GetProperty("approvalId").GetString() }));
        for (var i = 0; i < 20 && (await TopicsAsync()).Contains(topic); i++)
        {
            await Task.Delay(500, Ct);
        }

        Assert.DoesNotContain(topic, await TopicsAsync());
    }

    [Fact]
    public async Task Rejected_requests_never_run()
    {
        var client = await Client();
        var topic = Unique();
        var arguments = new Dictionary<string, object?> { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 };
        var id = Ok(await Call(client, "create_topic", arguments)).GetProperty("approvalId").GetString()!;

        Assert.True((await Approvals.DecideAsync(Guid.Parse(id), false, "carol", DateTimeOffset.UtcNow, Ct)).Ok);
        var result = await Call(client, "create_topic", new(arguments) { ["approvalId"] = id });

        Assert.True(result.IsError);
        Assert.Contains("rejected", Text(result));
        Assert.DoesNotContain(topic, await TopicsAsync());
    }

    [Fact]
    public async Task The_requester_cannot_approve_their_own_request()
    {
        var client = await Client();
        var id = Ok(await Call(client, "create_topic", new() { ["name"] = Unique(), ["partitions"] = 1, ["replicationFactor"] = 1 })).GetProperty("approvalId").GetString()!;

        var self = await Approvals.DecideAsync(Guid.Parse(id), true, "stdio", DateTimeOffset.UtcNow, Ct);   // "stdio" is the requester's name

        Assert.False(self.Ok);
        Assert.Contains("own request", self.Reason);
    }

    [Fact]
    public async Task An_approval_that_expires_before_it_is_used_does_nothing()
    {
        var shortLived = await server.SharedClientAsync("short", new(WriteEnv) { ["KafkaPilot__Writes__ApprovalLifetime"] = "00:00:02" });
        var topic = Unique();
        var arguments = new Dictionary<string, object?> { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 };
        var id = Ok(await Call(shortLived, "create_topic", arguments)).GetProperty("approvalId").GetString()!;
        await ApproveAsync(id);
        await Task.Delay(TimeSpan.FromSeconds(3), Ct);

        var result = await Call(shortLived, "create_topic", new(arguments) { ["approvalId"] = id });

        Assert.True(result.IsError);
        Assert.Contains("expired", Text(result));
        Assert.DoesNotContain(topic, await TopicsAsync());
    }

    [Fact]
    public async Task Without_the_approval_database_no_write_can_even_be_requested()
    {
        var noDb = await server.SharedClientAsync("no-db", new(WriteEnv) { ["KafkaPilot__Database__ConnectionString"] = "" });

        var result = await Call(noDb, "create_topic", new() { ["name"] = Unique(), ["partitions"] = 1, ["replicationFactor"] = 1 });

        Assert.True(result.IsError);
        Assert.Contains("need the approval database", Text(result));
    }

    [Fact]
    public async Task Both_steps_are_audited_and_an_unknown_approval_looks_the_same_as_someone_elses()
    {
        var client = await Client();
        var topic = Unique();
        await FlowAsync(client, "create_topic", new() { ["name"] = topic, ["partitions"] = 1, ["replicationFactor"] = 1 });

        await using var db = new DbFactory(server.ConnectionString).CreateDbContext();
        var rows = (await db.AuditLogs.AsNoTracking().Where(a => a.Tool == "create_topic").ToListAsync(Ct)).Where(r => r.ArgumentsJson.Contains(topic)).ToList();
        Assert.Equal(2, rows.Count);
        Assert.Contains(rows, r => r.ArgumentsJson.Contains("approvalId"));
        Assert.All(rows, r => Assert.Equal("ok", r.Outcome));

        var missing = await Call(client, "get_approval_status", new() { ["approvalId"] = Guid.NewGuid().ToString() });
        Assert.True(missing.IsError);
        Assert.Contains("was not found", Text(missing));
    }
}
