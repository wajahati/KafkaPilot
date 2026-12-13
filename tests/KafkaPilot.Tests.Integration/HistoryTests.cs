using Confluent.Kafka;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.PostgreSql;
using Xunit;

namespace KafkaPilot.Tests.Integration;

/// <summary>A real PostgreSQL with the migrations applied.</summary>
public sealed class PostgresFixture : IAsyncLifetime, IDbContextFactory<HistoryDbContext>
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:18-alpine").Build();

    public HistoryDbContext CreateDbContext() =>
        new(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql(_postgres.GetConnectionString()).Options);

    public async ValueTask InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = CreateDbContext();
        await db.Database.MigrateAsync();
    }

    public ValueTask DisposeAsync() => _postgres.DisposeAsync();
}

public class DiagnosticStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static DiagnosticFinding Finding(Severity severity) => new("PartitionOffline", severity, FindingKind.ConfirmedObservation, "desc",
        [new("kafka-admin", "offline", "orders[0]", DateTimeOffset.UnixEpoch)], "why", ["missing"], ["act"], ["verify"], DateTimeOffset.UnixEpoch);

    [Fact]
    public async Task Saves_run_findings_and_report_and_prunes_them_together()
    {
        var store = new DiagnosticStore(postgres);
        var at = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var run = new DiagnosticReport("consumer_group", "g", [Finding(Severity.Critical), Finding(Severity.Info)], ["a gap"], at);

        var (runId, reportId) = await store.SaveAsync("c", run, new("title", "# md", "{}"), Ct);
        var (_, noReport) = await store.SaveAsync("c", run with { CollectedAt = at.AddDays(-30) }, null, Ct);

        Assert.True(runId > 0 && reportId > 0);
        Assert.Null(noReport);
        await using (var db = postgres.CreateDbContext())
        {
            var saved = await db.DiagnosticRuns.Include(r => r.Findings).Include(r => r.Report).SingleAsync(r => r.Id == runId, Ct);
            Assert.Equal(("Critical", 2, "[\"a gap\"]"), (saved.MaxSeverity, saved.Findings.Count, saved.GapsJson));
            Assert.Equal("# md", saved.Report!.Markdown);
            Assert.Contains("orders[0]", saved.Findings[0].EvidenceJson);
        }

        Assert.Equal(1, await store.PruneAsync(at.AddDays(-1), Ct));
        await using var after = postgres.CreateDbContext();
        Assert.Equal(1, await after.DiagnosticRuns.CountAsync(Ct));
        Assert.Equal(2, await after.DiagnosticFindings.CountAsync(Ct));
        Assert.Equal(1, await after.IncidentReports.CountAsync(Ct));
    }
}

public class HistoryTests(PostgresFixture postgres, KafkaFixture kafka) : IClassFixture<PostgresFixture>, IClassFixture<KafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Round_trips_snapshots_in_order_and_prunes_old_ones()
    {
        var store = new LagHistoryStore(postgres);
        var now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        GroupLag Snapshot(DateTimeOffset at, long committed) => new("round-trip", EndOffsetBasis.HighWatermark,
            [PartitionLag.From(new(new("t", 0), committed, 0, 100)), PartitionLag.From(new(new("t", 1), null, 0, 7))], at);
        await store.SaveAsync("a", Snapshot(now, 40), Ct);
        await store.SaveAsync("a", Snapshot(now.AddMinutes(-10), 10), Ct);
        await store.SaveAsync("other-cluster", Snapshot(now, 99), Ct);

        var history = await store.GetAsync("a", "round-trip", now.AddHours(-1), Ct);

        Assert.Equal([90L, 60L], history.Select(h => h.TotalLag!.Value));
        Assert.All(history, h => Assert.Equal(LagStatus.NoCommittedOffset, h.Partitions[1].Status));

        Assert.Equal(2, await store.PruneAsync(now.AddMinutes(-5), Ct));
        Assert.Single(await store.GetAsync("a", "round-trip", now.AddHours(-1), Ct));
    }

    [Fact]
    public async Task Collector_records_real_group_lag()
    {
        var store = new LagHistoryStore(postgres);
        using var collector = new LagCollector(kafka.Reader, store, new DiagnosticStore(postgres), new AuditStore(postgres), new ApprovalStore(postgres), new KafkaClusterOptions { Name = "it" },
            new HistoryOptions(), TimeProvider.System, NullLogger<LagCollector>.Instance);

        await collector.CollectOnceAsync(Ct);

        var snapshot = Assert.Single(await store.GetAsync("it", KafkaFixture.Group, DateTimeOffset.UtcNow.AddMinutes(-5), Ct));
        Assert.Equal((6L, 1), (snapshot.TotalLag, snapshot.KnownPartitions));
    }

    // The all-brokers group listing fails as a whole while any one broker is down, which is when lag matters most.
    [Fact]
    public async Task Collector_keeps_recording_the_groups_it_saw_last_time_while_listing_groups_fails()
    {
        var store = new LagHistoryStore(postgres);
        var reader = new ListingCanFail(kafka.Reader);
        using var collector = new LagCollector(reader, store, new DiagnosticStore(postgres), new AuditStore(postgres), new ApprovalStore(postgres), new KafkaClusterOptions { Name = "it-outage" },
            new HistoryOptions(), TimeProvider.System, NullLogger<LagCollector>.Instance);

        reader.ListingFails = true;
        await Assert.ThrowsAsync<KafkaException>(() => collector.CollectOnceAsync(Ct));

        reader.ListingFails = false;
        await collector.CollectOnceAsync(Ct);
        reader.ListingFails = true;
        await collector.CollectOnceAsync(Ct);

        var snapshots = await store.GetAsync("it-outage", KafkaFixture.Group, DateTimeOffset.UtcNow.AddMinutes(-5), Ct);
        Assert.Equal(2, snapshots.Count);
        Assert.All(snapshots, s => Assert.Equal(6L, s.TotalLag));
    }

    private sealed class ListingCanFail(IKafkaReader inner) : IKafkaReader
    {
        public bool ListingFails { get; set; }

        public Task<IReadOnlyList<string>> ListConsumerGroupsAsync(CancellationToken cancellationToken) =>
            ListingFails ? throw new KafkaException(new Error(ErrorCode.Local_Transport)) : inner.ListConsumerGroupsAsync(cancellationToken);

        public Task<ClusterDescription> DescribeClusterAsync(CancellationToken cancellationToken) => inner.DescribeClusterAsync(cancellationToken);

        public Task<IReadOnlyList<TopicDescription>> ListTopicsAsync(CancellationToken cancellationToken) => inner.ListTopicsAsync(cancellationToken);

        public Task<IReadOnlyDictionary<string, string?>> GetTopicConfigAsync(string topic, CancellationToken cancellationToken) => inner.GetTopicConfigAsync(topic, cancellationToken);

        public Task<ConsumerGroup> DescribeConsumerGroupAsync(string groupId, CancellationToken cancellationToken) => inner.DescribeConsumerGroupAsync(groupId, cancellationToken);

        public Task<IReadOnlyList<PartitionOffsets>> GetTopicOffsetsAsync(string topic, EndOffsetBasis basis, CancellationToken cancellationToken) => inner.GetTopicOffsetsAsync(topic, basis, cancellationToken);

        public Task<IReadOnlyDictionary<int, long>> GetOffsetsForTimestampAsync(string topic, DateTimeOffset timestamp, CancellationToken cancellationToken) => inner.GetOffsetsForTimestampAsync(topic, timestamp, cancellationToken);

        public Task<IReadOnlyList<PartitionOffsets>> GetGroupOffsetsAsync(string groupId, EndOffsetBasis basis, CancellationToken cancellationToken) => inner.GetGroupOffsetsAsync(groupId, basis, cancellationToken);
    }
}
