using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging;
using Xunit;

namespace KafkaPilot.Tests.Integration.Secure;

/// <summary>
/// Every client path against a broker that requires TLS and authentication and enforces ACLs: what works, what is
/// refused, and that a refusal says why instead of just timing out.
/// </summary>
public class SecureClusterTests(SecureKafkaFixture kafka) : IClassFixture<SecureKafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly TimeSpan Short = TimeSpan.FromSeconds(4);

    private sealed class Capture<T> : ILogger<T>
    {
        public List<string> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add($"{logLevel}: {formatter(state, exception)} {exception}");
    }

    private static string Unique() => $"kp-{Guid.NewGuid():N}"[..20];

    private static KafkaClusterOptions Fast(KafkaClusterOptions options)
    {
        options.RequestTimeout = Short;
        return options;
    }

    private KafkaReader Reader(KafkaClusterOptions options, Capture<KafkaReader>? log = null) => new(options, log ?? new Capture<KafkaReader>());

    private KafkaClusterOptions As(string user, string password) => kafka.Sasl(user, password);

    // ---------------------------------------------------------------- what works

    [Fact]
    public async Task Sasl_plain_over_tls_serves_every_read_path()
    {
        using var reader = Reader(As("admin", SecureKafkaFixture.AdminPassword));

        var cluster = await reader.DescribeClusterAsync(Ct);
        var topic = (await reader.ListTopicsAsync(Ct)).Single(t => t.Name == SecureKafkaFixture.Topic);
        var group = await reader.DescribeConsumerGroupAsync(SecureKafkaFixture.Group, Ct);
        var lag = (await reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)).Select(PartitionLag.From).ToList();
        var offsets = await reader.GetTopicOffsetsAsync(SecureKafkaFixture.Topic, EndOffsetBasis.HighWatermark, Ct);
        var messages = await new MessageReader(As("admin", SecureKafkaFixture.AdminPassword), new MessageOptions(), new Capture<MessageReader>())
            .ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct);

        Assert.Single(cluster.Brokers);
        Assert.Equal(2, topic.Partitions.Count);
        Assert.Contains(SecureKafkaFixture.Group, await reader.ListConsumerGroupsAsync(Ct));
        Assert.Equal(GroupState.Empty, group.State);
        Assert.True((await reader.GetTopicConfigAsync(SecureKafkaFixture.Topic, Ct)).ContainsKey("retention.ms"));
        Assert.Equal([(LagStatus.Ok, 6L), (LagStatus.NoCommittedOffset, null)], lag.Select(l => (l.Status, l.Lag)));
        Assert.Equal([(0, 0L, 10L), (1, 0L, 10L)], offsets.Select(o => (o.Id.Partition, o.LogStart!.Value, o.End!.Value)));
        Assert.Equal(["0", "1", "2"], messages.Select(m => Encoding.UTF8.GetString(m.Value!)));
    }

    [Fact]
    public async Task Scram_sha_512_authenticates()
    {
        using var reader = Reader(kafka.Sasl("scram-user", SecureKafkaFixture.ScramPassword, "SCRAM-SHA-512"));

        Assert.Single((await reader.DescribeClusterAsync(Ct)).Brokers);
        Assert.Equal([4L, null], (await reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)).Select(o => o.Committed));
    }

    [Fact]
    public async Task A_client_certificate_authenticates_on_a_listener_that_requires_one()
    {
        using var reader = Reader(kafka.Mtls());

        Assert.Single((await reader.DescribeClusterAsync(Ct)).Brokers);
        Assert.Equal([4L, null], (await reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)).Select(o => o.Committed));
    }

    [Fact]
    public async Task The_writer_changes_things_over_the_secure_listener()
    {
        using var writer = new KafkaWriter(As("admin", SecureKafkaFixture.AdminPassword), new Capture<KafkaWriter>());
        using var reader = Reader(As("admin", SecureKafkaFixture.AdminPassword));
        var topic = Unique();

        await writer.CreateTopicAsync(topic, 1, 1, new Dictionary<string, string> { ["retention.ms"] = "60000" }, Ct);
        var (partition, offset) = await writer.ProduceAsync(topic, null, null, Encoding.UTF8.GetBytes("hello"), Ct);
        await writer.CommitOffsetsAsync("kp-secure-group", [(new TopicPartitionId(topic, 0), 1L)], Ct);
        await writer.IncreasePartitionsAsync(topic, 2, Ct);
        await writer.AlterTopicConfigAsync(topic, new Dictionary<string, string> { ["retention.ms"] = "120000" }, Ct);

        Assert.Equal((0, 0L), (partition, offset));
        // The broker applies a committed change a moment after the controller does, so a read right after a write can see the old value.
        Assert.Equal("120000", await Eventually(async () => (await reader.GetTopicConfigAsync(topic, Ct))["retention.ms"], v => v == "120000"));
        Assert.Equal(2, await Eventually(async () => (await reader.ListTopicsAsync(Ct)).Single(t => t.Name == topic).Partitions.Count, n => n == 2));
        Assert.Equal(1L, (await reader.GetGroupOffsetsAsync("kp-secure-group", EndOffsetBasis.HighWatermark, Ct)).Single(o => o.Id.Partition == 0).Committed);

        await writer.DeleteTopicAsync(topic, Ct);
    }

    private static async Task<T> Eventually<T>(Func<Task<T>> read, Func<T, bool> done)
    {
        for (var attempt = 1; ; attempt++)
        {
            var value = await read();
            if (done(value) || attempt >= 20)
            {
                return value;
            }

            await Task.Delay(500, Ct);
        }
    }

    // ---------------------------------------------------------------- what is refused, and why it says so

    [Theory]
    [InlineData("wrong password", "Authentication failed")]
    [InlineData("unknown user", "Authentication failed")]
    [InlineData("scram user with the PLAIN mechanism", "Authentication failed")]
    [InlineData("wrong scram password", "Authentication failed")]
    [InlineData("certificate from an unknown authority", "certificate verify failed")]
    [InlineData("name that is not on the certificate", "certificate verify failed")]
    [InlineData("no client certificate", "certificate required")]
    public async Task A_refused_connection_stays_bounded_and_names_the_reason(string scenario, string expected)
    {
        var options = Fast(scenario switch
        {
            "wrong password" => As("admin", "not-the-password"),
            "unknown user" => As("ghost", "whatever"),
            "scram user with the PLAIN mechanism" => As("scram-user", SecureKafkaFixture.ScramPassword),
            "wrong scram password" => kafka.Sasl("scram-user", "not-the-password", "SCRAM-SHA-512"),
            "certificate from an unknown authority" => WithCa(As("admin", SecureKafkaFixture.AdminPassword), kafka.RogueCaFile),
            "name that is not on the certificate" => kafka.Sasl("admin", SecureKafkaFixture.AdminPassword, host: "127.0.0.1"),
            "no client certificate" => kafka.Mtls(withClientCertificate: false),
            _ => throw new ArgumentOutOfRangeException(nameof(scenario)),
        });
        using var reader = Reader(options);

        var started = Stopwatch.StartNew();
        var error = await Assert.ThrowsAsync<KafkaException>(() => reader.DescribeClusterAsync(Ct));

        Assert.Contains(expected, error.Message);
        Assert.True(started.Elapsed < Short + TimeSpan.FromSeconds(4), $"took {started.Elapsed}");
    }

    [Fact]
    public async Task Every_client_path_says_why_a_password_was_refused()
    {
        var options = Fast(As("admin", "not-the-password"));
        using var reader = Reader(options);
        using var writer = new KafkaWriter(options, new Capture<KafkaWriter>());

        var errors = new List<Exception>
        {
            await Assert.ThrowsAsync<KafkaException>(() => reader.ListConsumerGroupsAsync(Ct)),
            await Assert.ThrowsAsync<KafkaException>(() => reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)),
            await Assert.ThrowsAsync<KafkaException>(() => reader.GetTopicOffsetsAsync(SecureKafkaFixture.Topic, EndOffsetBasis.HighWatermark, Ct)),
            await Assert.ThrowsAsync<KafkaException>(() => reader.ListTopicsAsync(Ct)),
            await Assert.ThrowsAsync<TimeoutException>(() => new MessageReader(options, new MessageOptions(), new Capture<MessageReader>()).ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct)),
            await Assert.ThrowsAsync<KafkaException>(() => writer.ProduceAsync(SecureKafkaFixture.Outbox, null, null, [1], Ct)),
            await Assert.ThrowsAsync<KafkaException>(() => writer.CreateTopicAsync(Unique(), 1, 1, new Dictionary<string, string>(), Ct)),
        };

        Assert.All(errors, e => Assert.Contains("Authentication failed", e.Message));
    }

    [Fact]
    public async Task A_plaintext_client_cannot_use_the_secured_listener()
    {
        var options = Fast(new KafkaClusterOptions { BootstrapServers = $"localhost:{kafka.SaslPort}" });
        using var reader = Reader(options);

        var started = Stopwatch.StartNew();
        await Assert.ThrowsAsync<KafkaException>(() => reader.DescribeClusterAsync(Ct));

        Assert.True(started.Elapsed < Short + TimeSpan.FromSeconds(4), $"took {started.Elapsed}");
    }

    [Fact]
    public async Task Hostname_checking_is_on_by_default_and_can_be_turned_off_deliberately()
    {
        var relaxed = kafka.Sasl("admin", SecureKafkaFixture.AdminPassword, host: "127.0.0.1");
        relaxed.Properties["ssl.endpoint.identification.algorithm"] = "none";
        using var reader = Reader(relaxed);

        Assert.Single((await reader.DescribeClusterAsync(Ct)).Brokers);
    }

    // ---------------------------------------------------------------- permissions

    [Fact]
    public async Task A_principal_with_read_permissions_serves_every_diagnostic_and_changes_nothing()
    {
        var options = Fast(As("reader", SecureKafkaFixture.ReaderPassword));
        using var reader = Reader(options);
        using var writer = new KafkaWriter(options, new Capture<KafkaWriter>());

        Assert.Equal([SecureKafkaFixture.Topic], (await reader.ListTopicsAsync(Ct)).Select(t => t.Name));
        Assert.Equal([SecureKafkaFixture.Group], await reader.ListConsumerGroupsAsync(Ct));
        Assert.Equal(GroupState.Empty, (await reader.DescribeConsumerGroupAsync(SecureKafkaFixture.Group, Ct)).State);
        Assert.NotEmpty(await reader.GetTopicConfigAsync(SecureKafkaFixture.Topic, Ct));
        Assert.Equal([4L, null], (await reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)).Select(o => o.Committed));
        Assert.Equal(3, (await new MessageReader(options, new MessageOptions(), new Capture<MessageReader>()).ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct)).Count);

        var produce = await Assert.ThrowsAnyAsync<KafkaException>(() => writer.ProduceAsync(SecureKafkaFixture.Topic, 0, null, [1], Ct));
        var create = await Assert.ThrowsAnyAsync<KafkaException>(() => writer.CreateTopicAsync(Unique(), 1, 1, new Dictionary<string, string>(), Ct));
        var commit = await Assert.ThrowsAnyAsync<KafkaException>(() => writer.CommitOffsetsAsync(SecureKafkaFixture.Group, [(new TopicPartitionId(SecureKafkaFixture.Topic, 0), 9L)], Ct));

        Assert.Contains("authorization failed", produce.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("Authorization failed", create.Message);
        Assert.Contains("Group authorization failed", commit.Message);
        var after = await reader.GetTopicOffsetsAsync(SecureKafkaFixture.Topic, EndOffsetBasis.HighWatermark, Ct);
        Assert.Equal([10L, 10L], after.Select(o => o.End!.Value));
        Assert.Equal([4L, null], (await reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct)).Select(o => o.Committed));
    }

    /// <summary>
    /// The message reader never joins or commits for a group, so being refused the group must not matter. Whether the
    /// broker's refusal reached the consumer before the first record used to decide if a read worked.
    /// </summary>
    [Fact]
    public async Task Reading_messages_does_not_depend_on_permission_for_any_consumer_group()
    {
        var options = Fast(As("reader", SecureKafkaFixture.ReaderPassword));
        var messages = new MessageReader(options, new MessageOptions(), new Capture<MessageReader>());

        // Many at once, so some consumers see the broker's group refusal before their first record.
        for (var round = 0; round < 3; round++)
        {
            var batches = await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => messages.ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct)));

            Assert.All(batches, batch => Assert.Equal(["0", "1", "2"], batch.Select(m => Encoding.UTF8.GetString(m.Value!))));
        }
    }

    [Fact]
    public async Task A_principal_that_may_only_append_can_produce_but_not_read_back()
    {
        var options = Fast(As("writer", SecureKafkaFixture.WriterPassword));
        using var writer = new KafkaWriter(options, new Capture<KafkaWriter>());

        var (_, offset) = await writer.ProduceAsync(SecureKafkaFixture.Outbox, null, null, Encoding.UTF8.GetBytes("appended"), Ct);
        var read = await Assert.ThrowsAsync<ConsumeException>(() => new MessageReader(options, new MessageOptions(), new Capture<MessageReader>()).ReadAsync(SecureKafkaFixture.Outbox, 0, 0, offset + 1, 1, Ct));

        Assert.True(offset >= 0);
        Assert.Contains("Topic authorization failed", read.Message);
    }

    [Fact]
    public async Task A_principal_without_permissions_sees_an_empty_cluster_and_is_never_shown_zero_lag()
    {
        var options = Fast(As("nobody", SecureKafkaFixture.NobodyPassword));
        using var reader = Reader(options);
        using var writer = new KafkaWriter(options, new Capture<KafkaWriter>());

        // Kafka hides what a principal may not describe: the cluster looks empty, which is not the same as being empty.
        Assert.Single((await reader.DescribeClusterAsync(Ct)).Brokers);
        Assert.Empty(await reader.ListTopicsAsync(Ct));
        Assert.Empty(await reader.ListConsumerGroupsAsync(Ct));

        // Lookups by name must not turn "hidden" into "no lag" or "no committed offsets".
        var group = await Assert.ThrowsAsync<ResourceNotFoundException>(() => reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct));
        var topic = await Assert.ThrowsAsync<ResourceNotFoundException>(() => reader.GetTopicOffsetsAsync(SecureKafkaFixture.Topic, EndOffsetBasis.HighWatermark, Ct));
        var config = await Assert.ThrowsAnyAsync<KafkaException>(() => reader.GetTopicConfigAsync(SecureKafkaFixture.Topic, Ct));

        Assert.Contains("not allowed to see it", group.Message);
        Assert.Contains("not allowed to see it", topic.Message);
        Assert.Contains("Topic authorization failed", config.Message);

        // Reading a topic it cannot see ends as a bounded "no records", never as an empty result; the message tools never get
        // this far because the offsets lookup above already refuses.
        var read = await Assert.ThrowsAsync<TimeoutException>(() => new MessageReader(options, new MessageOptions(), new Capture<MessageReader>()).ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct));
        Assert.Contains("No records", read.Message);

        // A commit that cannot find its coordinator ends at the request timeout, not a minute later, and says what to check.
        var started = Stopwatch.StartNew();
        var commit = await Assert.ThrowsAsync<KafkaException>(() => writer.CommitOffsetsAsync(SecureKafkaFixture.Group, [(new TopicPartitionId(SecureKafkaFixture.Topic, 0), 1L)], Ct));
        Assert.Contains("lack Describe and Read permission on the group", commit.Message);
        Assert.True(started.Elapsed < Short + TimeSpan.FromSeconds(4), $"took {started.Elapsed}");
    }

    // ---------------------------------------------------------------- secrets

    [Fact]
    public async Task Passwords_never_reach_logs_or_error_messages()
    {
        string[] secrets = [SecureKafkaFixture.AdminPassword, SecureKafkaFixture.ReaderPassword, SecureKafkaFixture.ScramPassword, "not-the-password"];
        var readerLog = new Capture<KafkaReader>();
        var writerLog = new Capture<KafkaWriter>();
        var messageLog = new Capture<MessageReader>();
        var seen = new List<string>();

        foreach (var options in new[] { As("admin", SecureKafkaFixture.AdminPassword), As("admin", "not-the-password"), kafka.Sasl("scram-user", "not-the-password", "SCRAM-SHA-512"), As("reader", SecureKafkaFixture.ReaderPassword) })
        {
            Fast(options);
            using var reader = Reader(options, readerLog);
            using var writer = new KafkaWriter(options, writerLog);
            foreach (var call in new Func<Task>[]
            {
                () => reader.DescribeClusterAsync(Ct),
                () => reader.GetGroupOffsetsAsync(SecureKafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct),
                () => new MessageReader(options, new MessageOptions(), messageLog).ReadAsync(SecureKafkaFixture.Topic, 0, 0, 3, 3, Ct),
                // The append-only topic: the admin login in this loop may really write, and "events" must stay as the fixture left it.
                () => writer.ProduceAsync(SecureKafkaFixture.Outbox, 0, null, [1], Ct),
            })
            {
                try { await call(); } catch (Exception e) { seen.Add(e.ToString()); }
            }
        }

        var everything = string.Join('\n', readerLog.Lines.Concat(writerLog.Lines).Concat(messageLog.Lines).Concat(seen));
        Assert.NotEmpty(readerLog.Lines);
        foreach (var secret in secrets)
        {
            Assert.DoesNotContain(secret, everything);
        }
    }

    private static KafkaClusterOptions WithCa(KafkaClusterOptions options, string caFile)
    {
        options.Properties["ssl.ca.location"] = caFile;
        return options;
    }
}
