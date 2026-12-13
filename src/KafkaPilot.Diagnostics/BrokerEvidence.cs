using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>Reads broker metrics for the collector and the metrics tool, and names what could not be read.</summary>
public static class BrokerEvidence
{
    /// <summary>
    /// Reads metrics of every reporting broker and the partition sizes. <c>Brokers</c> is null when none reported;
    /// <c>Gaps</c> says why, so silence is never read as zero traffic or no churn.
    /// </summary>
    public static async Task<(IReadOnlyList<BrokerMetrics>? Brokers, IReadOnlyList<PartitionSize>? Sizes, IReadOnlyList<string> Gaps)> ReadAsync(
        IBrokerMetricsSource? source, IEnumerable<int> clusterBrokers, TimeSpan window, CancellationToken cancellationToken)
    {
        if (source is null)
        {
            return (null, null, ["Broker metrics are not configured (no Prometheus), so throughput, ISR changes and partition sizes are unavailable."]);
        }

        try
        {
            var brokers = await source.GetBrokersAsync(window, cancellationToken);
            if (brokers.Count == 0)
            {
                return (null, null, ["No broker reported metrics: the JMX exporter is not installed on the brokers or Prometheus does not scrape it (see docs/metrics.md)."]);
            }

            var silent = clusterBrokers.Except(brokers.Select(b => b.BrokerId)).Order().ToList();
            IReadOnlyList<string> gaps = silent.Count == 0
                ? []
                : [$"Broker(s) {string.Join(", ", silent)} reported no metrics, so their throughput, ISR changes and log sizes are unknown (not zero)."];
            var sizes = await source.GetPartitionSizesAsync(cancellationToken);
            return (brokers, sizes.Count == 0 ? null : sizes, gaps);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            return (null, null, [$"Broker metrics could not be read ({e.GetType().Name})."]);
        }
    }
}
