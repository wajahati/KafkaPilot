using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>Everything rules may look at. Collected once, so rules stay pure.</summary>
/// <param name="Cluster">Brokers, or null when not collected.</param>
/// <param name="Topics">Topics in scope.</param>
/// <param name="Group">The group, or null for a cluster run.</param>
/// <param name="Lag">Lag at collection time.</param>
/// <param name="Trend">Trend over recorded history, or null when there is no history.</param>
/// <param name="Metrics">Application-reported metrics, or null when none exist.</param>
/// <param name="MetricsWindow">Window the metrics cover.</param>
/// <param name="TopicRetentionMs">retention.ms per topic; null for unlimited or unknown.</param>
/// <param name="CollectedAt">When the evidence was gathered.</param>
/// <param name="Brokers">Broker-reported metrics over <paramref name="MetricsWindow"/>, or null when none were read.</param>
/// <param name="PartitionSizes">Log size per partition from the brokers, or null when none were read.</param>
/// <param name="DeadLetters">Dead-letter topics found for the topics the group reads, or null when that was not assessed. Empty means none exist.</param>
public sealed record DiagnosticContext(
    ClusterDescription? Cluster,
    IReadOnlyList<TopicDescription> Topics,
    ConsumerGroup? Group,
    GroupLag? Lag,
    LagTrend? Trend,
    ConsumerMetrics? Metrics,
    TimeSpan MetricsWindow,
    IReadOnlyDictionary<string, long?> TopicRetentionMs,
    DateTimeOffset CollectedAt,
    IReadOnlyList<BrokerMetrics>? Brokers = null,
    IReadOnlyList<PartitionSize>? PartitionSizes = null,
    IReadOnlyList<DeadLetterEvidence>? DeadLetters = null);

/// <summary>Growth of one dead-letter topic, read from its offsets only (no record content).</summary>
/// <param name="Topic">The dead-letter topic.</param>
/// <param name="SourceTopic">The topic the group reads, from which the dead-letter topic's name was derived.</param>
/// <param name="RecordsInWindow">Records appended since the start of the window, by record timestamp, never counting offsets retention already deleted.</param>
/// <param name="RetainedRecords">Records the topic still holds.</param>
public sealed record DeadLetterEvidence(string Topic, string SourceTopic, long RecordsInWindow, long RetainedRecords);

/// <summary>A deterministic rule: same context, same findings.</summary>
public interface IDiagnosticRule
{
    /// <summary>Stable identifier reported on findings.</summary>
    string Id { get; }

    /// <summary>Returns nothing when the rule does not apply or lacks required evidence.</summary>
    IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext context);
}

/// <summary>Runs rules over collected evidence.</summary>
public sealed class DiagnosticEngine(IEnumerable<IDiagnosticRule> rules)
{
    /// <summary>The thirteen built-in rules.</summary>
    public static DiagnosticEngine Default(DiagnosticOptions options) => new(
    [
        new ConsumerGroupInactive(),
        new ConsumerLagIncreasing(),
        new ConsumerThroughputBelowIngress(options),
        new PartitionLagImbalance(options),
        new PartitionOffline(),
        new UnderReplicatedPartitions(),
        new IsrChurn(options),
        new PartitionSizeSkew(options),
        new FrequentConsumerRebalances(options),
        new ConsumerProcessingErrors(options),
        new PossibleDownstreamDependencyBottleneck(options),
        new ReplayRetentionRisk(options),
        new DeadLettersAccumulating(options),
    ]);

    /// <summary>Evaluates the rules (all, or only those named); findings are ordered most severe first.</summary>
    public DiagnosticReport Run(DiagnosticContext context, IReadOnlyList<string> evidenceGaps, IReadOnlySet<string>? onlyRules = null)
    {
        var findings = rules.Where(r => onlyRules is null || onlyRules.Contains(r.Id)).SelectMany(r => r.Evaluate(context))
            .OrderByDescending(f => f.Severity).ThenBy(f => f.RuleId, StringComparer.Ordinal)
            .ToList();
        return new(context.Group is null ? "cluster" : "consumer_group", context.Group?.GroupId, findings, evidenceGaps, context.CollectedAt);
    }
}
