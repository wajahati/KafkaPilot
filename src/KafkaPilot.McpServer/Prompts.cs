using System.ComponentModel;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Reusable investigation procedures. Tool names are in backticks so tests can check they exist.</summary>
[McpServerPromptType]
public sealed class KafkaPilotPrompts
{
    private const string Rules = """

        Rules for this investigation:
        - Use only numbers and facts returned by the tools. Do not estimate, extrapolate or calculate metrics yourself.
        - Unknown values are null; never treat them as zero. Say how many partitions had unknown lag.
        - Keep confirmed observations and inferred explanations apart. Say which is which, using each finding's kind.
        - Report the evidence gaps the tools list. Silence with gaps is not proof of health.
        - KafkaPilot is read-only. Recommend actions; do not claim any has been done.
        """;

    [McpServerPrompt(Name = "investigate_consumer_lag", Title = "Investigate consumer lag")]
    [Description("Find out why a consumer group is behind or falling further behind.")]
    public static string InvestigateConsumerLag(
        [Description("Consumer group id.")] string groupId, [Description("Window in minutes.")] int minutes = 15) => $"""
        Investigate why consumer group '{groupId}' has lag.

        1. Call `analyze_consumer_lag` for the current per-partition lag and its coverage.
        2. Call `get_consumer_lag_history` with minutes={minutes} for the trend, ingress and consumption rates.
        3. Call `run_consumer_group_diagnostics` with minutes={minutes}. Explain each finding with its evidence.
        4. If consumption is below ingress, call `analyze_processing_bottlenecks` and `analyze_consumer_performance`
           to say where time is spent (application code, a dependency, or failures).
        5. If lag is concentrated on a few partitions, call `get_consumer_assignments` to name the owning members.
        6. Conclude with the most likely cause, the evidence behind it, what is still unknown, recommended actions and
           how to verify they worked.
        {Rules}
        """;

    [McpServerPrompt(Name = "investigate_cluster_health", Title = "Investigate cluster health")]
    [Description("Assess whether the cluster is healthy and what to look at if it is not.")]
    public static string InvestigateClusterHealth() => $"""
        Assess the health of the Kafka cluster.

        1. Call `get_cluster_health`, then `run_cluster_diagnostics`.
        2. If there are offline or under-replicated partitions, call `describe_topic` for the affected topics and
           `get_broker_details` for any broker that holds replicas but is missing from membership.
        3. Call `get_partition_distribution` and say whether leaders and replicas are balanced.
        4. Summarise: verdict, affected topics and brokers, likely causes, recommended actions, and how to verify.
        {Rules}
        """;

    [McpServerPrompt(Name = "investigate_partition_imbalance", Title = "Investigate partition imbalance")]
    [Description("Work out whether uneven lag comes from a hot key or from a slow consumer.")]
    public static string InvestigatePartitionImbalance(
        [Description("Consumer group id.")] string groupId, [Description("Window in minutes.")] int minutes = 15) => $"""
        Investigate uneven lag across the partitions of consumer group '{groupId}'.

        1. Call `get_consumer_offsets` and identify the partitions with the highest and lowest lag.
        2. Call `run_consumer_group_diagnostics` with minutes={minutes} and read the PartitionLagImbalance finding.
        3. Call `get_consumer_lag_history` with minutes={minutes}; compare per-partition ingress. Higher ingress on the
           busy partition suggests a hot key; similar ingress suggests a slow or stuck consumer.
        4. Call `get_consumer_assignments` to name the member that owns the busy partition.
        5. Call `get_partition_distribution` for the topic to rule out an uneven broker leadership spread.
        {Rules}
        """;

    [McpServerPrompt(Name = "investigate_message_failures", Title = "Investigate message processing failures")]
    [Description("Investigate failed processing and retries reported by a consumer application.")]
    public static string InvestigateMessageFailures(
        [Description("Consumer group id.")] string groupId, [Description("Window in minutes.")] int minutes = 15) => $"""
        Investigate message processing failures in consumer group '{groupId}'.

        1. Call `analyze_consumer_performance` with minutes={minutes} for failure, retry and success rates.
        2. Call `run_consumer_group_diagnostics` and read the ConsumerProcessingErrors finding.
        3. Call `check_replay_readiness` to see whether records that failed can still be replayed.
        4. For exception types, call `analyze_message_failures` on the group's dead-letter topic (for example orders-dlq).
           It works only for topics on the message allow-list. If the call is refused, the message tools are off or the
           topic is not allowed: say so, and tell the user which application metric label (error_type) and which
           dead-letter topic to look at instead.
        {Rules}
        """;

    [McpServerPrompt(Name = "investigate_consumer_rebalances", Title = "Investigate consumer rebalances")]
    [Description("Find out whether a group rebalances too often, and why that matters.")]
    public static string InvestigateConsumerRebalances(
        [Description("Consumer group id.")] string groupId, [Description("Window in minutes.")] int minutes = 30) => $"""
        Investigate rebalances of consumer group '{groupId}'.

        1. Call `describe_consumer_group` for the current state and members.
        2. Call `analyze_rebalance_events` with minutes={minutes}. Kafka keeps no rebalance history, so this relies on
           the application's metrics; if they are missing, say that the answer is unknown.
        3. Call `get_consumer_lag_history` to see whether lag grew during the same period.
        4. Explain common causes (members joining or leaving, missed session timeouts, processing longer than
           max.poll.interval.ms) and which are plausible here, labelled as inferences unless a finding confirms them.
        {Rules}
        """;

    [McpServerPrompt(Name = "review_topic_durability", Title = "Review topic durability")]
    [Description("Review replication and durability settings of a topic.")]
    public static string ReviewTopicDurability([Description("Topic name.")] string topic) => $"""
        Review the durability of topic '{topic}'.

        1. Call `audit_topic_durability` and explain each flag in plain words, with its severity.
        2. Call `describe_topic` and `get_partition_distribution` for this topic to check replica placement and sync.
        3. Call `run_topic_diagnostics` for offline or under-replicated partitions.
        4. List what could not be checked (producer acks and idempotence are not visible to Kafka metadata) and
           recommend concrete setting changes.
        {Rules}
        """;

    [McpServerPrompt(Name = "prepare_kafka_incident_report", Title = "Prepare a Kafka incident report")]
    [Description("Produce an incident report for a consumer group from evidence.")]
    public static string PrepareKafkaIncidentReport(
        [Description("Consumer group id.")] string groupId, [Description("Window in minutes.")] int minutes = 30) => $"""
        Prepare an incident report for consumer group '{groupId}'.

        1. Call `generate_incident_report` with minutes={minutes}. The report is saved by the server.
        2. Present its summary, key facts and findings in order of severity, with evidence for each.
        3. Add a short timeline using `get_consumer_lag_history` only if history is available; otherwise say it is not.
        4. End with evidence gaps, recommended actions and verification steps exactly as the tool returned them.
        {Rules}
        """;
}
