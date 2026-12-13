namespace KafkaPilot.Core;

/// <summary>How urgent a finding is.</summary>
public enum Severity
{
    /// <summary>Worth knowing.</summary>
    Info,
    /// <summary>Needs attention.</summary>
    Warning,
    /// <summary>Data loss or outage is happening or imminent.</summary>
    Critical,
}

/// <summary>Separates what was measured from what was concluded.</summary>
public enum FindingKind
{
    /// <summary>Directly measured.</summary>
    ConfirmedObservation,
    /// <summary>A likely explanation consistent with the measurements.</summary>
    InferredExplanation,
}

/// <summary>One measured fact backing a finding.</summary>
public sealed record Evidence(string Source, string Name, string Value, DateTimeOffset ObservedAt);

/// <summary>Result of a diagnostic rule.</summary>
public sealed record DiagnosticFinding(
    string RuleId,
    Severity Severity,
    FindingKind Kind,
    string Description,
    IReadOnlyList<Evidence> Evidence,
    string ConfidenceRationale,
    IReadOnlyList<string> MissingEvidence,
    IReadOnlyList<string> RecommendedActions,
    IReadOnlyList<string> VerificationSteps,
    DateTimeOffset Timestamp);

/// <summary>Application-side consumer measurements over a window; null means not reported.</summary>
public sealed record ConsumerMetrics(
    double? ProcessedPerSecond,
    double? FailuresPerSecond,
    double? RetriesPerSecond,
    TimeSpan? ProcessingLatencyP95,
    TimeSpan? DependencyLatencyP95,
    double? Rebalances);

/// <summary>
/// One broker's own measurements, from its JMX exporter. A null field was not reported, which is unknown and not zero.
/// Rates are per second over the window; <paramref name="IsrShrinks"/> and <paramref name="IsrExpands"/> are counts in it.
/// </summary>
public sealed record BrokerMetrics(
    int BrokerId,
    double? BytesInPerSecond,
    double? BytesOutPerSecond,
    double? MessagesInPerSecond,
    double? IsrShrinks,
    double? IsrExpands,
    double? UnderReplicatedPartitions,
    double? UnderMinIsrPartitions,
    double? LogBytes);

/// <summary>Bytes a partition's log occupies on disk, taken from the largest replica.</summary>
public sealed record PartitionSize(TopicPartitionId Id, long Bytes);

/// <summary>Outcome of one diagnostic run.</summary>
/// <param name="Scope">What was examined: "consumer_group" or "cluster".</param>
/// <param name="Name">The group id, or null for the cluster.</param>
/// <param name="Findings">Most severe first.</param>
/// <param name="EvidenceGaps">Evidence that could not be collected, so that silence is not read as health.</param>
/// <param name="CollectedAt">When the evidence was gathered.</param>
public sealed record DiagnosticReport(
    string Scope,
    string? Name,
    IReadOnlyList<DiagnosticFinding> Findings,
    IReadOnlyList<string> EvidenceGaps,
    DateTimeOffset CollectedAt);

/// <summary>Stable text for input checks shared by every entry point.</summary>
public static class InputRules
{
    /// <summary>Kafka topic names: 1-249 characters of a-z, A-Z, 0-9, '.', '_' and '-', and not "." or "..".</summary>
    public static bool IsValidTopic(string? topic) =>
        topic is { Length: > 0 and <= 249 } && topic is not ("." or "..") && topic.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-');

    /// <summary>Consumer group ids: 1-255 characters, no control characters.</summary>
    public static bool IsValidGroup(string? groupId) =>
        !string.IsNullOrWhiteSpace(groupId) && groupId.Length <= 255 && !groupId.Any(char.IsControl);
}
