using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace KafkaPilot.Tests.Integration;

public class ApprovalStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private readonly ApprovalStore _store = new(postgres);

    private Task<Guid> Create(string tool = "create_topic", string hash = "h1", string by = "agent", TimeSpan? ttl = null) =>
        _store.CreateAsync("c", tool, "{}", hash, "summary", by, ttl ?? TimeSpan.FromMinutes(15), Now, Ct);

    [Fact]
    public async Task An_approval_runs_once_and_only_after_a_human_approved_it()
    {
        var id = await Create();

        Assert.False((await _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct)).Ok);            // pending: nothing runs
        Assert.True((await _store.DecideAsync(id, true, "carol", Now, Ct)).Ok);
        Assert.True((await _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct)).Ok);
        var again = await _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct);

        Assert.False(again.Ok);
        Assert.Contains("already been used", again.Reason);
        await _store.CompleteAsync(id, true, "done", Now, Ct);
        var row = (await _store.GetAsync(id, Ct))!;
        Assert.Equal((ApprovalStatus.Executed, "carol", "done"), (row.Status, row.DecidedBy, row.Result));
    }

    [Fact]
    public async Task Nobody_can_approve_their_own_request_and_a_request_is_decided_once()
    {
        var id = await Create(by: "agent");

        var self = await _store.DecideAsync(id, true, "agent", Now, Ct);
        Assert.False(self.Ok);
        Assert.Contains("own request", self.Reason);

        Assert.True((await _store.DecideAsync(id, true, "carol", Now, Ct)).Ok);
        var second = await _store.DecideAsync(id, false, "dave", Now, Ct);
        Assert.False(second.Ok);
        Assert.Contains("not Pending", second.Reason);
    }

    [Fact]
    public async Task A_rejected_request_can_never_run()
    {
        var id = await Create();
        await _store.DecideAsync(id, false, "carol", Now, Ct);

        var claim = await _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct);

        Assert.False(claim.Ok);
        Assert.Contains("rejected", claim.Reason);
    }

    [Fact]
    public async Task Changed_parameters_a_different_tool_or_a_different_caller_do_not_use_up_the_approval()
    {
        var id = await Create();
        await _store.DecideAsync(id, true, "carol", Now, Ct);

        Assert.Contains("parameters differ", (await _store.ClaimAsync(id, "create_topic", "OTHER", "agent", Now, Ct)).Reason);
        Assert.Contains("is for create_topic", (await _store.ClaimAsync(id, "delete_topic", "h1", "agent", Now, Ct)).Reason);
        Assert.Contains("different caller", (await _store.ClaimAsync(id, "create_topic", "h1", "someone-else", Now, Ct)).Reason);

        Assert.True((await _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct)).Ok);   // the genuine request still works
    }

    [Fact]
    public async Task Expired_requests_cannot_be_approved_or_run()
    {
        var pending = await Create(ttl: TimeSpan.FromMinutes(5));
        var approved = await Create(ttl: TimeSpan.FromMinutes(5));
        await _store.DecideAsync(approved, true, "carol", Now, Ct);
        var later = Now.AddMinutes(6);

        Assert.Contains("expired", (await _store.DecideAsync(pending, true, "carol", later, Ct)).Reason);
        Assert.Contains("expired", (await _store.ClaimAsync(approved, "create_topic", "h1", "agent", later, Ct)).Reason);
    }

    [Fact]
    public async Task Unknown_ids_are_reported()
    {
        Assert.Contains("No such", (await _store.DecideAsync(Guid.NewGuid(), true, "carol", Now, Ct)).Reason);
        Assert.Contains("No such", (await _store.ClaimAsync(Guid.NewGuid(), "t", "h", "agent", Now, Ct)).Reason);
    }

    [Fact]
    public async Task Ten_callers_racing_for_one_approval_produce_exactly_one_winner()
    {
        var id = await Create();
        await _store.DecideAsync(id, true, "carol", Now, Ct);

        var results = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => Task.Run(() => _store.ClaimAsync(id, "create_topic", "h1", "agent", Now, Ct), Ct)));

        Assert.Equal(1, results.Count(r => r.Ok));
    }

    [Fact]
    public async Task Listing_filters_by_status_and_pruning_removes_old_requests()
    {
        var old = await _store.CreateAsync("list-cluster", "t", "{}", "h", "s", "agent", TimeSpan.FromMinutes(1), Now.AddDays(-30), Ct);
        var fresh = await _store.CreateAsync("list-cluster", "t", "{}", "h", "s", "agent", TimeSpan.FromMinutes(1), Now, Ct);
        await _store.DecideAsync(fresh, true, "carol", Now, Ct);

        Assert.Equal([fresh], (await _store.ListAsync("list-cluster", ApprovalStatus.Approved, 10, Ct)).Select(a => a.Id));
        Assert.Equal(2, (await _store.ListAsync("list-cluster", null, 10, Ct)).Count);
        Assert.True(await _store.PruneAsync(Now.AddDays(-1), Ct) >= 1);
        Assert.Null(await _store.GetAsync(old, Ct));
    }
}

public class KafkaWriterTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private KafkaWriter Writer() => new(new KafkaClusterOptions { BootstrapServers = kafka.BootstrapServers, RequestTimeout = TimeSpan.FromSeconds(15) }, NullLogger<KafkaWriter>.Instance);

    private static string Unique(string prefix) => $"{prefix}-{Guid.NewGuid():N}"[..24];

    [Fact]
    public async Task Creates_a_topic_with_configuration_and_refuses_to_create_it_twice()
    {
        using var writer = Writer();
        var topic = Unique("created");

        await writer.CreateTopicAsync(topic, 3, 1, new Dictionary<string, string> { ["retention.ms"] = "3600000" }, Ct);

        Assert.Equal(3, await Eventually.Read(async () => (await kafka.Reader.ListTopicsAsync(Ct)).SingleOrDefault(t => t.Name == topic)?.Partitions.Count ?? 0, n => n == 3, Ct));
        Assert.Equal("3600000", await Eventually.Read(async () => (await kafka.Reader.GetTopicConfigAsync(topic, Ct))["retention.ms"], v => v == "3600000", Ct));
        var duplicate = await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CreateTopicAsync(topic, 3, 1, new Dictionary<string, string>(), Ct));
        Assert.Contains("already exists", duplicate.Message);
    }

    [Fact]
    public async Task Produces_a_record_that_can_be_read_back_from_where_it_landed()
    {
        using var writer = Writer();
        var topic = Unique("produced");
        await writer.CreateTopicAsync(topic, 2, 1, new Dictionary<string, string>(), Ct);

        var (partition, offset) = await writer.ProduceAsync(topic, 1, Encoding.UTF8.GetBytes("k"), Encoding.UTF8.GetBytes("hello"), Ct);

        Assert.Equal((1, 0L), (partition, offset));
        var read = await new MessageReader(new KafkaClusterOptions { BootstrapServers = kafka.BootstrapServers }, new MessageOptions(), NullLogger<MessageReader>.Instance)
            .ReadAsync(topic, 1, 0, 1, 1, Ct);
        Assert.Equal("hello", Encoding.UTF8.GetString(read.Single().Value!));
    }

    [Fact]
    public async Task Raises_the_partition_count_and_changes_configuration()
    {
        using var writer = Writer();
        var topic = Unique("altered");
        await writer.CreateTopicAsync(topic, 2, 1, new Dictionary<string, string>(), Ct);

        await writer.IncreasePartitionsAsync(topic, 4, Ct);
        await writer.AlterTopicConfigAsync(topic, new Dictionary<string, string> { ["retention.ms"] = "120000", ["max.message.bytes"] = "2000000" }, Ct);

        Assert.Equal(4, await Eventually.Read(async () => (await kafka.Reader.ListTopicsAsync(Ct)).Single(t => t.Name == topic).Partitions.Count, n => n == 4, Ct));
        var config = await Eventually.Read(() => kafka.Reader.GetTopicConfigAsync(topic, Ct), c => c["retention.ms"] == "120000" && c["max.message.bytes"] == "2000000", Ct);
        Assert.Equal(("120000", "2000000"), (config["retention.ms"], config["max.message.bytes"]));
    }

    [Fact]
    public async Task Deletes_a_topic()
    {
        using var writer = Writer();
        var topic = Unique("deleted");
        await writer.CreateTopicAsync(topic, 1, 1, new Dictionary<string, string>(), Ct);

        await writer.DeleteTopicAsync(topic, Ct);

        for (var i = 0; i < 20 && (await kafka.Reader.ListTopicsAsync(Ct)).Any(t => t.Name == topic); i++)
        {
            await Task.Delay(500, Ct);
        }

        Assert.DoesNotContain(await kafka.Reader.ListTopicsAsync(Ct), t => t.Name == topic);
    }

    [Fact]
    public async Task Commits_offsets_for_a_group_with_no_members_and_refuses_when_it_has_some()
    {
        using var writer = Writer();
        var topic = Unique("offsets");
        await writer.CreateTopicAsync(topic, 1, 1, new Dictionary<string, string>(), Ct);
        for (var i = 0; i < 5; i++)
        {
            await writer.ProduceAsync(topic, 0, null, Encoding.UTF8.GetBytes($"{i}"), Ct);
        }

        var emptyGroup = Unique("empty-group");
        await writer.CommitOffsetsAsync(emptyGroup, [(new TopicPartitionId(topic, 0), 3L)], Ct);
        var offsets = await kafka.Reader.GetGroupOffsetsAsync(emptyGroup, EndOffsetBasis.HighWatermark, Ct);
        Assert.Equal(3L, offsets.Single().Committed);

        var activeGroup = Unique("active-group");
        using var member = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = kafka.BootstrapServers, GroupId = activeGroup, AutoOffsetReset = AutoOffsetReset.Earliest }).Build();
        member.Subscribe(topic);
        for (var i = 0; i < 100 && member.Assignment.Count == 0; i++)
        {
            member.Consume(TimeSpan.FromMilliseconds(200));
        }

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CommitOffsetsAsync(activeGroup, [(new TopicPartitionId(topic, 0), 1L)], Ct));
        Assert.Contains("active members", refused.Message);
        member.Close();
    }

    [Fact]
    public async Task Finds_offsets_by_timestamp_and_falls_back_to_the_end_when_nothing_is_that_recent()
    {
        using var writer = Writer();
        var topic = Unique("timestamps");
        await writer.CreateTopicAsync(topic, 1, 1, new Dictionary<string, string>(), Ct);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        var t0 = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        for (var i = 0; i < 3; i++)
        {
            await producer.ProduceAsync(new TopicPartition(topic, 0), new Message<Null, string> { Value = $"{i}", Timestamp = new Timestamp(t0.AddHours(i)) }, Ct);
        }

        var middle = await kafka.Reader.GetOffsetsForTimestampAsync(topic, t0.AddMinutes(90), Ct);   // between record 1 and 2
        var beyond = await kafka.Reader.GetOffsetsForTimestampAsync(topic, t0.AddDays(1), Ct);

        Assert.Equal(2L, middle[0]);
        Assert.Equal(3L, beyond[0]);
    }
}

public class AuditStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>The first write in a process is slow; warming it up must not leave a row, and must be safe to ask for repeatedly.</summary>
    [Fact]
    public async Task Warming_up_runs_once_and_leaves_no_trace()
    {
        var store = new AuditStore(postgres);

        await Task.WhenAll(store.WarmUpAsync(), store.WarmUpAsync());
        await store.WarmUpAsync();

        await using var db = postgres.CreateDbContext();
        Assert.False(await db.AuditLogs.AnyAsync(a => a.Tool == "(warm-up)", Ct));
        Assert.Same(store.WarmUpAsync(), store.WarmUpAsync());
    }

    [Fact]
    public async Task Real_writes_after_a_warm_up_are_kept()
    {
        var store = new AuditStore(postgres);
        await store.WarmUpAsync();

        await store.WriteAsync(new AuditLogRow { Cluster = "c", Caller = "t", Tool = "after-warm-up", ArgumentsJson = "{}", Outcome = "ok", OccurredAt = DateTimeOffset.UtcNow }, Ct);

        await using var db = postgres.CreateDbContext();
        Assert.True(await db.AuditLogs.AnyAsync(a => a.Tool == "after-warm-up", Ct));
    }
}
