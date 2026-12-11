using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>A structured investigation record, also rendered as Markdown.</summary>
/// <param name="Title">One line naming the subject.</param>
/// <param name="GeneratedAt">When the evidence was gathered.</param>
/// <param name="Scope">"consumer_group" or "cluster".</param>
/// <param name="Subject">Group id, or null for the cluster.</param>
/// <param name="HighestSeverity">Most severe finding, or null when no rule fired.</param>
/// <param name="Summary">Deterministic text built from the findings.</param>
/// <param name="KeyFacts">Measured values that frame the findings.</param>
/// <param name="Findings">Most severe first.</param>
/// <param name="EvidenceGaps">What could not be collected.</param>
/// <param name="RecommendedActions">Actions from all findings, most severe first, without duplicates.</param>
/// <param name="VerificationSteps">Checks from all findings, without duplicates.</param>
/// <param name="Markdown">The same content for people.</param>
/// <param name="StoredId">Database id when the report was saved.</param>
public sealed record IncidentReport(
    string Title,
    DateTimeOffset GeneratedAt,
    string Scope,
    string? Subject,
    Severity? HighestSeverity,
    string Summary,
    IReadOnlyList<string> KeyFacts,
    IReadOnlyList<DiagnosticFinding> Findings,
    IReadOnlyList<string> EvidenceGaps,
    IReadOnlyList<string> RecommendedActions,
    IReadOnlyList<string> VerificationSteps,
    string Markdown,
    long? StoredId = null)
{
    /// <summary>Camel-case names and enums as text; used wherever the report is serialised, so stored and served JSON agree.</summary>
    public static JsonSerializerOptions JsonOptions { get; } = new(JsonSerializerDefaults.Web) { Converters = { new JsonStringEnumConverter() } };

    /// <summary>The report as JSON.</summary>
    public string ToJson() => JsonSerializer.Serialize(this, JsonOptions);

    /// <summary>Builds a report from a diagnostic run and the context it ran on.</summary>
    public static IncidentReport From(DiagnosticReport report, DiagnosticContext context)
    {
        var title = report.Name is null ? "Kafka cluster diagnostics" : $"Consumer group '{report.Name}'";
        var findings = report.Findings;
        Severity? highest = findings.Count == 0 ? null : findings.Max(f => f.Severity);
        var summary = findings.Count == 0
            ? $"No rule fired on the evidence collected.{(report.EvidenceGaps.Count > 0 ? $" {report.EvidenceGaps.Count} evidence gap(s) limit what that means." : "")}"
            : $"{findings.Count} finding(s): {findings.Count(f => f.Severity == Severity.Critical)} critical, {findings.Count(f => f.Severity == Severity.Warning)} warning, {findings.Count(f => f.Severity == Severity.Info)} info. " +
              $"Most severe: {findings[0].RuleId} - {findings[0].Description}";

        var facts = BuildKeyFacts(context);
        var actions = findings.SelectMany(f => f.RecommendedActions).Distinct().ToList();
        var verification = findings.SelectMany(f => f.VerificationSteps).Distinct().ToList();
        var markdown = Render(title, report, highest, summary, facts, actions, verification);
        return new(title, report.CollectedAt, report.Scope, report.Name, highest, summary, facts, findings, report.EvidenceGaps, actions, verification, markdown);
    }

    private static List<string> BuildKeyFacts(DiagnosticContext c)
    {
        var facts = new List<string>();
        if (c.Group is { } g)
        {
            facts.Add($"Group state: {g.State}, {g.Members.Count} member(s)");
        }

        if (c.Lag is { } lag)
        {
            facts.Add($"Total lag: {lag.TotalLag?.ToString() ?? "unknown"} across {lag.KnownPartitions} of {lag.Partitions.Count} partition(s) with known lag");
        }

        if (c.Trend is { Direction: not TrendDirection.InsufficientData } t)
        {
            facts.Add($"Lag trend: {t.Direction} ({t.LagGrowthPerSecond:0.##}/s) over {t.Samples} snapshots");
            facts.Add($"Incoming {t.IngressPerSecond:0.##}/s, consumed {t.ConsumedPerSecond:0.##}/s");
        }

        if (c.Cluster is { } cluster)
        {
            facts.Add($"Brokers: {cluster.Brokers.Count}");
        }

        facts.Add($"Topics examined: {c.Topics.Count}");
        return facts;
    }

    private static string Render(string title, DiagnosticReport report, Severity? highest, string summary,
        List<string> facts, List<string> actions, List<string> verification)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"# {title}").AppendLine();
        sb.AppendLine($"Evidence collected {report.CollectedAt:u}. Highest severity: {highest?.ToString() ?? "none"}.").AppendLine();
        sb.AppendLine("## Summary").AppendLine().AppendLine(summary).AppendLine();
        sb.AppendLine("## Key facts").AppendLine();
        facts.ForEach(f => sb.AppendLine($"- {f}"));
        sb.AppendLine().AppendLine("## Findings").AppendLine();
        if (report.Findings.Count == 0)
        {
            sb.AppendLine("None.").AppendLine();
        }

        foreach (var f in report.Findings)
        {
            var kind = f.Kind == FindingKind.ConfirmedObservation ? "confirmed observation" : "inferred explanation";
            sb.AppendLine($"### {f.Severity}: {f.RuleId} ({kind})").AppendLine().AppendLine(f.Description).AppendLine();
            sb.AppendLine("Evidence:");
            f.Evidence.ToList().ForEach(e => sb.AppendLine($"- {e.Name}: {e.Value} ({e.Source})"));
            sb.AppendLine().AppendLine($"Why: {f.ConfidenceRationale}").AppendLine();
            if (f.MissingEvidence.Count > 0)
            {
                sb.AppendLine("Missing evidence:");
                f.MissingEvidence.ToList().ForEach(m => sb.AppendLine($"- {m}"));
                sb.AppendLine();
            }
        }

        sb.AppendLine("## Evidence gaps").AppendLine();
        if (report.EvidenceGaps.Count == 0)
        {
            sb.AppendLine("None.");
        }

        report.EvidenceGaps.ToList().ForEach(g => sb.AppendLine($"- {g}"));
        sb.AppendLine().AppendLine("## Recommended actions").AppendLine();
        for (var i = 0; i < actions.Count; i++)
        {
            sb.AppendLine($"{i + 1}. {actions[i]}");
        }

        sb.AppendLine().AppendLine("## Verification").AppendLine();
        verification.ForEach(v => sb.AppendLine($"- {v}"));
        return sb.ToString();
    }
}
