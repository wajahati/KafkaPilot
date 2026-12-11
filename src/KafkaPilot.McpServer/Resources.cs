using System.ComponentModel;
using System.Reflection;
using System.Text.Json;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Read-only context an agent can load without calling a tool.</summary>
[McpServerResourceType]
public sealed class KafkaPilotResources(
    IKafkaReader kafka, KafkaClusterOptions cluster, DiagnosticOptions thresholds, TimeProvider clock,
    ILagHistoryStore? history = null, IConsumerMetricsSource? metrics = null, DiagnosticStore? store = null)
{
    private const int MaxGroups = 50;
    private static string Json(object value) => JsonSerializer.Serialize(value, IncidentReport.JsonOptions);

    [McpServerResource(UriTemplate = "kafkapilot://clusters", Name = "configured_clusters", MimeType = "application/json")]
    [Description("The cluster this server is configured for and which optional capabilities are enabled. Credentials are never included.")]
    public string Clusters() => Json(new[]
    {
        new
        {
            cluster.Name,
            BootstrapServers = cluster.BootstrapServers,
            Security = cluster.Properties.ContainsKey("security.protocol") ? cluster.Properties["security.protocol"] : "default (PLAINTEXT)",
            LagHistory = history is not null,
            ApplicationMetrics = metrics is not null,
            SavedReports = store is not null,
        },
    });

    [McpServerResource(UriTemplate = "kafkapilot://cluster/metadata", Name = "cluster_metadata", MimeType = "application/json")]
    [Description("Cluster id and brokers.")]
    public async Task<string> Metadata(CancellationToken cancellationToken) => Json(await kafka.DescribeClusterAsync(cancellationToken));

    [McpServerResource(UriTemplate = "kafkapilot://cluster/health", Name = "cluster_health", MimeType = "application/json")]
    [Description("Cluster health verdict, with offline and under-replicated partitions.")]
    public async Task<string> Health(CancellationToken cancellationToken) =>
        Json(ClusterHealth.Assess(await kafka.DescribeClusterAsync(cancellationToken), await kafka.ListTopicsAsync(cancellationToken), clock.GetUtcNow()));

    [McpServerResource(UriTemplate = "kafkapilot://topics", Name = "topic_catalogue", MimeType = "application/json")]
    [Description("All non-internal topics with partition count and replication factor.")]
    public async Task<string> Topics(CancellationToken cancellationToken) => Json((await kafka.ListTopicsAsync(cancellationToken))
        .Where(t => !t.IsInternal)
        .Select(t => new { t.Name, Partitions = t.Partitions.Count, ReplicationFactor = t.Partitions.Count == 0 ? 0 : t.Partitions.Max(p => p.Replicas.Count) }));

    [McpServerResource(UriTemplate = "kafkapilot://consumer-groups", Name = "consumer_group_catalogue", MimeType = "application/json")]
    [Description("Consumer groups with state and member count (first 50).")]
    public async Task<string> ConsumerGroups(CancellationToken cancellationToken)
    {
        var ids = await kafka.ListConsumerGroupsAsync(cancellationToken);
        var groups = new List<object>();
        foreach (var id in ids.Take(MaxGroups))
        {
            var group = await kafka.DescribeConsumerGroupAsync(id, cancellationToken);
            groups.Add(new { group.GroupId, State = group.State.ToString(), Members = group.Members.Count });
        }

        return Json(new { Total = ids.Count, Groups = groups, Truncated = ids.Count > MaxGroups });
    }

    [McpServerResource(UriTemplate = "kafkapilot://diagnostics/latest", Name = "latest_diagnostics", MimeType = "application/json")]
    [Description("The ten most recent saved diagnostic runs (created by generate_incident_report), with the rules that fired.")]
    public async Task<string> LatestDiagnostics(CancellationToken cancellationToken) => store is null
        ? Json(new { Runs = Array.Empty<object>(), Note = "No database is configured, so diagnostic runs are not saved." })
        : Json(new { Runs = await store.LatestAsync(cluster.Name, 10, cancellationToken) });

    [McpServerResource(UriTemplate = "kafkapilot://rules", Name = "diagnostic_rules", MimeType = "text/markdown")]
    [Description("What each diagnostic rule means, followed by the thresholds in effect.")]
    public string Rules() => Embedded("rules.md") + "\n\n## Thresholds in effect\n\n```json\n" +
        JsonSerializer.Serialize(thresholds, new JsonSerializerOptions(IncidentReport.JsonOptions) { WriteIndented = true }) + "\n```\n";

    [McpServerResource(UriTemplate = "kafkapilot://docs/kafka-operations", Name = "kafka_operations_documentation", MimeType = "text/markdown")]
    [Description("Short Kafka operations reference: consumer group states, lag, durability, rebalances, skew.")]
    public string OperationsDocumentation() => Embedded("kafka-operations.md");

    private static string Embedded(string name)
    {
        using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream(name)
            ?? throw new InvalidOperationException($"Embedded document {name} is missing from the build.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
