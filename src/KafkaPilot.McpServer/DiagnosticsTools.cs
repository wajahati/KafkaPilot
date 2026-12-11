using System.ComponentModel;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>
/// Deterministic diagnostics. The rules run in code over collected evidence; nothing here is estimated by a model.
/// <paramref name="store"/> is null when no database is configured.
/// </summary>
[McpServerToolType]
public sealed class DiagnosticsTools(EvidenceCollector collector, DiagnosticEngine engine, KafkaClusterOptions cluster, DiagnosticStore? store = null)
{
    [McpServerTool(Name = "run_consumer_group_diagnostics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Run all diagnostic rules for a consumer group. Each finding has evidence, a rationale, missing evidence, recommended actions and verification steps; evidenceGaps lists what could not be collected.")]
    public async Task<DiagnosticReport> RunConsumerGroupDiagnostics(
        [Description("Consumer group id.")] string groupId,
        [Description("History and metrics window, 1 to 1440 minutes.")] int minutes = 15,
        CancellationToken cancellationToken = default)
    {
        Validate(groupId, minutes);
        var (context, gaps) = await collector.CollectGroupAsync(groupId, TimeSpan.FromMinutes(minutes), cancellationToken);
        return engine.Run(context, gaps);
    }

    [McpServerTool(Name = "run_cluster_diagnostics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Run the cluster-level rules: offline and under-replicated partitions.")]
    public async Task<DiagnosticReport> RunClusterDiagnostics(CancellationToken cancellationToken)
    {
        var (context, gaps) = await collector.CollectClusterAsync(cancellationToken);
        return engine.Run(context, gaps);
    }

    // Saves the run and report to KafkaPilot's own database (not to Kafka), so this tool is not read-only.
    [McpServerTool(Name = "generate_incident_report", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Investigate a consumer group and produce a structured incident report (summary, key facts, findings, evidence gaps, actions, verification) with a Markdown rendering. The run and report are saved when a database is configured.")]
    public async Task<IncidentReport> GenerateIncidentReport(
        [Description("Consumer group id.")] string groupId,
        [Description("History and metrics window, 1 to 1440 minutes.")] int minutes = 15,
        CancellationToken cancellationToken = default)
    {
        Validate(groupId, minutes);
        var (context, gaps) = await collector.CollectGroupAsync(groupId, TimeSpan.FromMinutes(minutes), cancellationToken);
        var run = engine.Run(context, gaps);
        var report = IncidentReport.From(run, context);
        if (store is null)
        {
            return report;
        }

        var (_, reportId) = await store.SaveAsync(cluster.Name, run, new(report.Title, report.Markdown, report.ToJson()), cancellationToken);
        return report with { StoredId = reportId };
    }

    private static void Validate(string groupId, int minutes)
    {
        if (!InputRules.IsValidGroup(groupId))
        {
            throw new McpException("Invalid consumer group id: 1-255 characters without control characters.");
        }

        if (minutes is < 1 or > 1440)
        {
            throw new McpException("minutes must be between 1 and 1440.");
        }
    }
}
