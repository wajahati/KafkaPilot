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
    [Description("Run the cluster-level rules: offline and under-replicated partitions, and, when broker metrics are available, ISR churn and partition size skew.")]
    public async Task<DiagnosticReport> RunClusterDiagnostics(CancellationToken cancellationToken)
    {
        var (context, gaps) = await collector.CollectClusterAsync(cancellationToken);
        return engine.Run(context, gaps);
    }

    [McpServerTool(Name = "run_topic_diagnostics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Run the partition rules (offline, under-replicated, and size skew when broker metrics are available) over one topic.")]
    public async Task<DiagnosticReport> RunTopicDiagnostics([Description("Topic name.")] string topic, CancellationToken cancellationToken)
    {
        ValidateTopic(topic);
        var (context, gaps) = await collector.CollectTopicAsync(topic, null, cancellationToken);
        return engine.Run(context, gaps);
    }

    [McpServerTool(Name = "run_partition_diagnostics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Run the partition rules (offline, under-replicated) over one partition.")]
    public async Task<DiagnosticReport> RunPartitionDiagnostics(
        [Description("Topic name.")] string topic, [Description("Partition number.")] int partition, CancellationToken cancellationToken)
    {
        ValidateTopic(topic);
        if (partition is < 0 or > 1_000_000)
        {
            throw new McpException("partition must be between 0 and 1000000.");
        }

        var (context, gaps) = await collector.CollectTopicAsync(topic, partition, cancellationToken);
        return engine.Run(context, gaps);
    }

    [McpServerTool(Name = "analyze_rebalance_events", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Whether a group rebalances often, from the application's own metrics. Kafka keeps no rebalance history, so without application metrics this reports an evidence gap, not 'no rebalances'.")]
    public Task<DiagnosticReport> AnalyzeRebalanceEvents(
        [Description("Consumer group id.")] string groupId, [Description("Window, 1 to 1440 minutes.")] int minutes = 15, CancellationToken cancellationToken = default) =>
        RunSubsetAsync(groupId, minutes, ["FrequentConsumerRebalances"], cancellationToken);

    [McpServerTool(Name = "analyze_processing_bottlenecks", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Why a group falls behind: consumption against ingress, failures, records piling up in its dead-letter topic, and a possible downstream dependency bottleneck, from lag history, application metrics and Kafka offsets.")]
    public Task<DiagnosticReport> AnalyzeProcessingBottlenecks(
        [Description("Consumer group id.")] string groupId, [Description("Window, 1 to 1440 minutes.")] int minutes = 15, CancellationToken cancellationToken = default) =>
        RunSubsetAsync(groupId, minutes, ["ConsumerThroughputBelowIngress", "PossibleDownstreamDependencyBottleneck", "ConsumerProcessingErrors", "DeadLettersAccumulating"], cancellationToken);

    [McpServerTool(Name = "check_replay_readiness", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Can the group still replay from its committed offsets, or has retention deleted (or will soon delete) records it has not read? No findings with gaps is not a guarantee.")]
    public Task<DiagnosticReport> CheckReplayReadiness(
        [Description("Consumer group id.")] string groupId, [Description("Window, 1 to 1440 minutes.")] int minutes = 15, CancellationToken cancellationToken = default) =>
        RunSubsetAsync(groupId, minutes, ["ReplayRetentionRisk"], cancellationToken);

    private async Task<DiagnosticReport> RunSubsetAsync(string groupId, int minutes, HashSet<string> rules, CancellationToken cancellationToken)
    {
        Validate(groupId, minutes);
        var (context, gaps) = await collector.CollectGroupAsync(groupId, TimeSpan.FromMinutes(minutes), cancellationToken);
        return engine.Run(context, gaps, rules);
    }

    private static void ValidateTopic(string topic)
    {
        if (!InputRules.IsValidTopic(topic))
        {
            throw new McpException("Invalid topic name: use 1-249 characters from a-z, A-Z, 0-9, '.', '_' and '-'.");
        }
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
