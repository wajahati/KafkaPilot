using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Integration;

public class DeadLetterEvidenceTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Counts_the_records_added_to_a_dead_letter_topic_in_the_window_by_timestamp()
    {
        const string source = "invoices", dead = "invoices-dlq", group = "invoice-workers";
        var servers = kafka.BootstrapServers;

        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = servers }).Build())
        {
            await admin.CreateTopicsAsync(
                [new TopicSpecification { Name = source, NumPartitions = 1, ReplicationFactor = 1 }, new TopicSpecification { Name = dead, NumPartitions = 1, ReplicationFactor = 1 }]);
        }

        using (var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = servers }).Build())
        {
            await producer.ProduceAsync(source, new Message<Null, string> { Value = "invoice" }, Ct);
            // Four records stamped two hours ago, then six now: a ten-minute window must see only the six.
            for (var i = 0; i < 4; i++)
            {
                await producer.ProduceAsync(dead, new Message<Null, string> { Value = $"old {i}", Timestamp = new Timestamp(DateTimeOffset.UtcNow.AddHours(-2)) }, Ct);
            }

            for (var i = 0; i < 6; i++)
            {
                await producer.ProduceAsync(dead, new Message<Null, string> { Value = $"new {i}" }, Ct);
            }
        }

        await CommitAsync(servers, group, new TopicPartitionOffset(source, 0, 1));

        var collector = new EvidenceCollector(kafka.Reader, TimeProvider.System, new TrendOptions(), new DiagnosticOptions(), "test");
        var (context, gaps) = await collector.CollectGroupAsync(group, TimeSpan.FromMinutes(10), Ct);

        var evidence = Assert.Single(context.DeadLetters!);
        Assert.Equal((dead, source, 6L, 10L), (evidence.Topic, evidence.SourceTopic, evidence.RecordsInWindow, evidence.RetainedRecords));
        Assert.DoesNotContain(gaps, g => g.Contains("dead-letter", StringComparison.OrdinalIgnoreCase));

        var report = DiagnosticEngine.Default(new DiagnosticOptions()).Run(context, gaps, new HashSet<string> { "DeadLettersAccumulating" });
        var finding = Assert.Single(report.Findings);
        Assert.Equal((Severity.Info, FindingKind.ConfirmedObservation), (finding.Severity, finding.Kind));
        Assert.Contains("'invoices-dlq'", finding.Description);

        // A window that reaches back before the old records counts all ten.
        var (wide, _) = await collector.CollectGroupAsync(group, TimeSpan.FromHours(3), Ct);
        Assert.Equal(10L, Assert.Single(wide.DeadLetters!).RecordsInWindow);
    }

    // The offsets topic is created on first use, so the first commit can meet a coordinator that is not ready.
    private static async Task CommitAsync(string servers, string group, TopicPartitionOffset offset)
    {
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = servers, GroupId = group, EnableAutoCommit = false }).Build();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                consumer.Commit([offset]);
                break;
            }
            catch (KafkaException e) when (attempt < 20 && e.Error.Code is ErrorCode.NotCoordinatorForGroup or ErrorCode.GroupLoadInProgress or ErrorCode.GroupCoordinatorNotAvailable)
            {
                await Task.Delay(500, Ct);
            }
        }

        consumer.Close();
    }
}
