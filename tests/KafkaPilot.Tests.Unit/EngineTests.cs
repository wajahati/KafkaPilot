using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class EngineTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    /// <summary>The slow-consumer incident: 20/s in, 4/s out, one hot partition, failures, slow dependency.</summary>
    private static DiagnosticContext Incident()
    {
        var lag = new GroupLag("order-processing", EndOffsetBasis.HighWatermark,
            [.. new long[] { 36, 36, 47, 923, 41, 42 }.Select((l, i) => PartitionLag.From(new(new("orders", i), 1000 - l, 0, 1000)))], Now);
        var trend = new LagTrend(TrendDirection.Growing, 10, TimeSpan.FromMinutes(2), 16, 500, 20, 4, null,
            [.. Enumerable.Range(0, 6).Select(i => new PartitionRate(new("orders", i), i == 3 ? 16 : 0.8, 0.7))], []);
        return new(new("c", 1, [new(1, "a", 9092, null)]),
            [new("orders", false, [new(0, 1, [1, 2], [1]), new(1, null, [1, 2], [])])],
            new("order-processing", GroupState.Stable, "range", [new("m", "c", "h", null, [])]),
            lag, trend, new ConsumerMetrics(4, 1.2, 1, TimeSpan.FromMilliseconds(490), TimeSpan.FromMilliseconds(450), 4),
            TimeSpan.FromMinutes(5), new Dictionary<string, long?> { ["orders"] = 60_000 }, Now);
    }

    [Fact]
    public void Findings_come_most_severe_first_and_every_field_is_filled()
    {
        var report = DiagnosticEngine.Default(new()).Run(Incident(), []);

        Assert.Equal(report.Findings.Select(f => f.Severity).OrderDescending(), report.Findings.Select(f => f.Severity));
        Assert.True(report.Findings.Count >= 7);
        foreach (var f in report.Findings)
        {
            Assert.False(string.IsNullOrWhiteSpace(f.RuleId + f.Description + f.ConfidenceRationale));
            Assert.NotEmpty(f.Evidence);
            Assert.NotEmpty(f.RecommendedActions);
            Assert.NotEmpty(f.VerificationSteps);
            Assert.Equal(Now, f.Timestamp);
            Assert.All(f.Evidence, e => Assert.False(string.IsNullOrWhiteSpace(e.Source + e.Name + e.Value)));
        }
    }

    [Fact]
    public void The_incident_is_explained_by_the_expected_rules()
    {
        var ids = DiagnosticEngine.Default(new()).Run(Incident(), []).Findings.Select(f => f.RuleId).ToHashSet();

        Assert.Superset(
            new HashSet<string>
            {
                "ConsumerLagIncreasing", "ConsumerThroughputBelowIngress", "PartitionLagImbalance", "PartitionOffline",
                "UnderReplicatedPartitions", "FrequentConsumerRebalances", "ConsumerProcessingErrors",
                "PossibleDownstreamDependencyBottleneck", "ReplayRetentionRisk",
            },
            ids);
    }

    [Fact]
    public void Same_evidence_gives_the_same_report() =>
        Assert.Equal(
            DiagnosticEngine.Default(new()).Run(Incident(), []).Findings.Select(f => (f.RuleId, f.Severity, f.Description)),
            DiagnosticEngine.Default(new()).Run(Incident(), []).Findings.Select(f => (f.RuleId, f.Severity, f.Description)));

    [Fact]
    public void A_healthy_group_produces_no_findings()
    {
        var healthy = Incident() with
        {
            Topics = [new("orders", false, [new(0, 1, [1, 2], [1, 2])])],
            Lag = new GroupLag("g", EndOffsetBasis.HighWatermark, [PartitionLag.From(new(new("orders", 0), 100, 0, 100))], Now),
            Trend = new LagTrend(TrendDirection.Stable, 10, TimeSpan.FromMinutes(2), 0, 0, 20, 20, null, [], []),
            Metrics = new ConsumerMetrics(20, 0, 0, TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(2), 1),
        };

        Assert.Empty(DiagnosticEngine.Default(new()).Run(healthy, []).Findings);
    }

    [Fact]
    public void Incident_report_summarises_and_renders_every_finding()
    {
        var context = Incident();
        var report = IncidentReport.From(DiagnosticEngine.Default(new()).Run(context, ["Lag history is not configured."]), context);

        Assert.Equal(Severity.Critical, report.HighestSeverity);
        Assert.StartsWith("Consumer group 'order-processing'", report.Title);
        Assert.Contains("critical", report.Summary);
        Assert.All(report.Findings, f => Assert.Contains(f.RuleId, report.Markdown));
        Assert.Contains("## Evidence gaps", report.Markdown);
        Assert.Contains("Lag history is not configured.", report.Markdown);
        Assert.Equal(report.RecommendedActions.Count, report.RecommendedActions.Distinct().Count());
    }

    [Fact]
    public void Empty_report_does_not_claim_health_when_evidence_is_missing()
    {
        var context = Incident() with { Topics = [], Trend = null, Metrics = null, Lag = null };
        var report = IncidentReport.From(new("consumer_group", "g", [], ["a gap", "another gap"], Now), context);

        Assert.Null(report.HighestSeverity);
        Assert.Contains("No rule fired", report.Summary);
        Assert.Contains("2 evidence gap(s)", report.Summary);
    }

    [Fact]
    public void Report_json_uses_names_for_enums()
    {
        var context = Incident();
        var json = IncidentReport.From(DiagnosticEngine.Default(new()).Run(context, []), context).ToJson();

        Assert.Contains("\"highestSeverity\":\"Critical\"", json);
        Assert.Contains("\"kind\":\"ConfirmedObservation\"", json);
    }
}
