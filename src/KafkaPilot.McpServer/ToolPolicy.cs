using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>What kind of access a tool needs. Policy allows or denies whole categories.</summary>
public enum ToolCategory
{
    /// <summary>Metadata, offsets and configuration.</summary>
    Read,
    /// <summary>Rule-based analysis; may save results to KafkaPilot's own database.</summary>
    Diagnostics,
    /// <summary>Reads message content, which can be sensitive.</summary>
    Messages,
    /// <summary>Changes Kafka, reversibly.</summary>
    Write,
    /// <summary>Changes Kafka in a way that loses data or cannot be undone.</summary>
    Destructive,
}

/// <summary>Which categories are on and which tools are individually denied. Bound from KafkaPilot:Authorization.</summary>
public sealed class AuthorizationOptions
{
    /// <summary>Comma-separated categories that are enabled. Write and Destructive are off unless listed.</summary>
    public string Categories { get; set; } = "Read,Diagnostics,Messages";

    /// <summary>Comma-separated tool names that are denied even if their category is enabled.</summary>
    public string DeniedTools { get; set; } = "";
}

/// <summary>Decides, for every tool call and listing, whether the configured policy allows the tool.</summary>
public sealed class ToolPolicy
{
    private static readonly Dictionary<string, ToolCategory> Categories = new(StringComparer.Ordinal)
    {
        ["get_cluster_health"] = ToolCategory.Read, ["describe_cluster"] = ToolCategory.Read, ["list_brokers"] = ToolCategory.Read,
        ["get_broker_details"] = ToolCategory.Read, ["get_cluster_metrics"] = ToolCategory.Read, ["list_topics"] = ToolCategory.Read,
        ["describe_topic"] = ToolCategory.Read, ["get_topic_configuration"] = ToolCategory.Read, ["get_partition_details"] = ToolCategory.Read,
        ["get_partition_distribution"] = ToolCategory.Read, ["audit_topic_durability"] = ToolCategory.Read, ["list_consumer_groups"] = ToolCategory.Read,
        ["describe_consumer_group"] = ToolCategory.Read, ["get_consumer_assignments"] = ToolCategory.Read, ["get_consumer_offsets"] = ToolCategory.Read,
        ["analyze_consumer_lag"] = ToolCategory.Read, ["get_consumer_lag_history"] = ToolCategory.Read, ["analyze_consumer_performance"] = ToolCategory.Read,
        ["run_consumer_group_diagnostics"] = ToolCategory.Diagnostics, ["run_cluster_diagnostics"] = ToolCategory.Diagnostics,
        ["run_topic_diagnostics"] = ToolCategory.Diagnostics, ["run_partition_diagnostics"] = ToolCategory.Diagnostics,
        ["analyze_rebalance_events"] = ToolCategory.Diagnostics, ["analyze_processing_bottlenecks"] = ToolCategory.Diagnostics,
        ["check_replay_readiness"] = ToolCategory.Diagnostics, ["generate_incident_report"] = ToolCategory.Diagnostics,
        ["get_approval_status"] = ToolCategory.Read,
        ["create_topic"] = ToolCategory.Write, ["produce_message"] = ToolCategory.Write, ["increase_partitions"] = ToolCategory.Write,
        ["alter_topic_config"] = ToolCategory.Write, ["reset_consumer_offsets"] = ToolCategory.Write, ["delete_topic"] = ToolCategory.Destructive,
        ["inspect_messages"] = ToolCategory.Messages, ["search_messages"] = ToolCategory.Messages, ["get_dead_letter_messages"] = ToolCategory.Messages,
        ["analyze_message_failures"] = ToolCategory.Messages, ["get_message_metadata"] = ToolCategory.Messages,
    };

    private readonly HashSet<ToolCategory> _enabled;
    private readonly HashSet<string> _denied;

    /// <summary>Parses the options; an unknown category name is a configuration error, not silently ignored.</summary>
    public ToolPolicy(AuthorizationOptions options)
    {
        _enabled = [.. Split(options.Categories).Select(name => Enum.TryParse<ToolCategory>(name, true, out var c)
            ? c : throw new InvalidOperationException($"Unknown tool category '{name}'. Valid: {string.Join(", ", Enum.GetNames<ToolCategory>())}."))];
        _denied = [.. Split(options.DeniedTools)];
    }

    /// <summary>The category of a tool, or null when the tool is not in the policy table (which means it is denied).</summary>
    public static ToolCategory? CategoryOf(string tool) => Categories.TryGetValue(tool, out var category) ? category : null;

    /// <summary>True when the tool's category is enabled and the tool is not individually denied.</summary>
    public bool IsAllowed(string tool) => CategoryOf(tool) is { } category && _enabled.Contains(category) && !_denied.Contains(tool);

    /// <summary>The global policy, narrowed by the caller's own categories.</summary>
    public bool IsAllowed(string tool, Caller caller) =>
        IsAllowed(tool) && (caller.Categories is null || (CategoryOf(tool) is { } category && caller.Categories.Contains(category)));

    /// <summary>Why a tool is not available to this caller.</summary>
    public string Explain(string tool, Caller caller) => IsAllowed(tool) && !IsAllowed(tool, caller)
        ? $"Tool '{tool}' needs the {CategoryOf(tool)} category, which the API key '{caller.Name}' does not have."
        : Explain(tool);

    /// <summary>Why a tool is not available, in words an agent or person can act on.</summary>
    public string Explain(string tool) => CategoryOf(tool) is not { } category
        ? $"Tool '{tool}' is not covered by the authorization policy, so it is denied."
        : _denied.Contains(tool)
            ? $"Tool '{tool}' is denied by KafkaPilot:Authorization:DeniedTools."
            : $"Tool '{tool}' needs the {category} category, which is not enabled (KafkaPilot:Authorization:Categories).";

    /// <summary>Hides tools the policy denies, so an agent is not offered what it cannot use.</summary>
    public McpRequestHandler<ListToolsRequestParams, ListToolsResult> FilterListing(McpRequestHandler<ListToolsRequestParams, ListToolsResult> next) =>
        async (request, cancellationToken) =>
        {
            var result = await next(request, cancellationToken);
            var caller = Caller.From(request.User);
            result.Tools = [.. result.Tools.Where(t => IsAllowed(t.Name, caller))];
            return result;
        };

    private static IEnumerable<string> Split(string text) =>
        text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
}
