namespace KafkaPilot.Diagnostics;

/// <summary>Thresholds for the rules. Defaults are starting points; tune them to the workload.</summary>
public sealed class DiagnosticOptions
{
    /// <summary>A group's busiest partition must lag at least this much to count as imbalanced.</summary>
    public long MinLagForImbalance { get; set; } = 100;

    /// <summary>Busiest partition lag divided by the median partition lag.</summary>
    public double ImbalanceRatio { get; set; } = 3;

    /// <summary>A partition whose ingress is this many times the median is a hot partition.</summary>
    public double HotPartitionIngressRatio { get; set; } = 3;

    /// <summary>Consumption this far below ingress (fraction) is a shortfall.</summary>
    public double ThroughputShortfall { get; set; } = 0.1;

    /// <summary>Failed attempts as a share of attempts that raises a warning.</summary>
    public double ErrorRatioWarning { get; set; } = 0.01;

    /// <summary>Failed attempts as a share of attempts that is critical.</summary>
    public double ErrorRatioCritical { get; set; } = 0.1;

    /// <summary>Rebalances within the window that count as frequent.</summary>
    public double RebalanceCountThreshold { get; set; } = 3;

    /// <summary>Share of p95 processing time spent in the dependency that points at it.</summary>
    public double DependencyShare { get; set; } = 0.5;

    /// <summary>Estimated age of the oldest unread record, as a share of retention, that raises a warning.</summary>
    public double RetentionRiskFraction { get; set; } = 0.8;

    /// <summary>Window over which broker metrics are measured for cluster and topic runs.</summary>
    public TimeSpan BrokerMetricsWindow { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>ISR shrinks on one broker within the window that count as churn (a single shrink is normal during a restart).</summary>
    public double IsrShrinkThreshold { get; set; } = 3;

    /// <summary>Largest partition of a topic divided by the median partition size.</summary>
    public double PartitionSizeRatio { get; set; } = 3;

    /// <summary>A partition must hold at least this many bytes to count as skewed.</summary>
    public long MinPartitionSizeBytes { get; set; } = 1024 * 1024;

    /// <summary>
    /// Appended to a topic a group reads to name its dead-letter topic (orders becomes orders-dlq). Empty turns dead-letter evidence off.
    /// A convention, not something Kafka records, so a group whose dead-letter topic is named differently is not covered.
    /// </summary>
    public string DeadLetterSuffix { get; set; } = "-dlq";

    /// <summary>Records added to one dead-letter topic within the window that raise a warning; fewer are informational.</summary>
    public long DeadLetterRecordsWarning { get; set; } = 10;

    /// <summary>History whose newest snapshot is older than this is treated as stale.</summary>
    public TimeSpan HistoryMaxAge { get; set; } = TimeSpan.FromSeconds(60);
}
