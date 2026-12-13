using System.Globalization;
using System.Text.Json;
using KafkaPilot.Core;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// <see cref="IConsumerMetricsSource"/> and <see cref="IBrokerMetricsSource"/> over the Prometheus HTTP API. Expects the
/// kafkapilot.* instruments labelled with consumer_group, and the broker JMX exporter series labelled with broker_id
/// (see docs/metrics.md).
/// </summary>
public sealed class PrometheusMetricsSource(HttpClient http) : IConsumerMetricsSource, IBrokerMetricsSource
{
    /// <inheritdoc />
    public async Task<ConsumerMetrics?> GetAsync(string groupId, TimeSpan window, CancellationToken cancellationToken)
    {
        // The id goes inside a quoted PromQL label value.
        var selector = $"consumer_group=\"{groupId.Replace("\\", @"\\").Replace("\"", "\\\"")}\"";
        var range = $"[{(long)window.TotalSeconds}s]";

        Task<double?> Query(string promql) => QueryAsync(promql, cancellationToken);
        Task<double?> P95(string histogram) => Query($"histogram_quantile(0.95, sum by (le) (rate({histogram}_bucket{{{selector}}}{range})))");

        var processed = Query($"sum(rate(kafkapilot_messages_consumed_total{{{selector}}}{range}))");
        var failures = Query($"sum(rate(kafkapilot_processing_failures_total{{{selector}}}{range}))");
        var retries = Query($"sum(rate(kafkapilot_processing_retries_total{{{selector}}}{range}))");
        var processing = P95("kafkapilot_processing_duration_seconds");
        var dependency = P95("kafkapilot_dependency_duration_seconds");
        var rebalances = Query($"sum(increase(kafkapilot_rebalances_total{{{selector}}}{range}))");
        await Task.WhenAll(processed, failures, retries, processing, dependency, rebalances);

        var metrics = new ConsumerMetrics(await processed, await failures, await retries,
            Seconds(await processing), Seconds(await dependency), await rebalances);
        return metrics == new ConsumerMetrics(null, null, null, null, null, null) ? null : metrics;

        static TimeSpan? Seconds(double? value) => value is { } v ? TimeSpan.FromSeconds(v) : null;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<BrokerMetrics>> GetBrokersAsync(TimeSpan window, CancellationToken cancellationToken)
    {
        var range = $"[{(long)window.TotalSeconds}s]";
        Task<Dictionary<int, double>> ByBroker(string promql) => QueryByBrokerAsync(promql, cancellationToken);
        Task<Dictionary<int, double>> Rate(string counter) => ByBroker($"sum by (broker_id) (rate({counter}{range}))");
        Task<Dictionary<int, double>> Increase(string counter) => ByBroker($"sum by (broker_id) (increase({counter}{range}))");

        // A broker that reports its partition count is scraped; anything else about it may still be missing.
        var reporting = ByBroker("sum by (broker_id) (kafka_server_replicamanager_partitioncount)");
        var bytesIn = Rate("kafka_server_brokertopicmetrics_bytesinpersec_total");
        var bytesOut = Rate("kafka_server_brokertopicmetrics_bytesoutpersec_total");
        var messagesIn = Rate("kafka_server_brokertopicmetrics_messagesinpersec_total");
        var shrinks = Increase("kafka_server_replicamanager_isrshrinkspersec_total");
        var expands = Increase("kafka_server_replicamanager_isrexpandspersec_total");
        var under = ByBroker("sum by (broker_id) (kafka_server_replicamanager_underreplicatedpartitions)");
        var underMin = ByBroker("sum by (broker_id) (kafka_server_replicamanager_underminisrpartitioncount)");
        var logBytes = ByBroker("sum by (broker_id) (kafka_log_size_bytes)");
        await Task.WhenAll(reporting, bytesIn, bytesOut, messagesIn, shrinks, expands, under, underMin, logBytes);

        return [.. (await reporting).Keys.Order().Select(id => new BrokerMetrics(
            id, Get(bytesIn, id), Get(bytesOut, id), Get(messagesIn, id), Get(shrinks, id), Get(expands, id),
            Get(under, id), Get(underMin, id), Get(logBytes, id)))];

        static double? Get(Task<Dictionary<int, double>> task, int id) => task.Result.TryGetValue(id, out var value) ? value : null;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<PartitionSize>> GetPartitionSizesAsync(CancellationToken cancellationToken)
    {
        // Internal topics (__consumer_offsets, __cluster_metadata) are left out; replicas of one partition are the same size, so take the largest.
        var series = await QueryVectorAsync("max by (topic, partition) (kafka_log_size_bytes{topic!~\"__.*\"})", cancellationToken);
        return [.. series
            .Where(s => s.Labels.TryGetValue("topic", out _) && s.Labels.TryGetValue("partition", out var p) && int.TryParse(p, CultureInfo.InvariantCulture, out _))
            .Select(s => new PartitionSize(new(s.Labels["topic"], int.Parse(s.Labels["partition"], CultureInfo.InvariantCulture)), (long)s.Value))];
    }

    // The first sample of an instant vector; null when there is no series or the value is not a number.
    private async Task<double?> QueryAsync(string promql, CancellationToken cancellationToken) =>
        (await QueryVectorAsync(promql, cancellationToken)) is [var first, ..] ? first.Value : null;

    // Series keyed by their broker_id label; series without a numeric one are ignored.
    private async Task<Dictionary<int, double>> QueryByBrokerAsync(string promql, CancellationToken cancellationToken)
    {
        var result = new Dictionary<int, double>();
        foreach (var (labels, value) in await QueryVectorAsync(promql, cancellationToken))
        {
            if (labels.TryGetValue("broker_id", out var id) && int.TryParse(id, CultureInfo.InvariantCulture, out var broker))
            {
                result[broker] = value;
            }
        }

        return result;
    }

    // Every series of an instant vector with a finite value.
    private async Task<IReadOnlyList<(IReadOnlyDictionary<string, string> Labels, double Value)>> QueryVectorAsync(string promql, CancellationToken cancellationToken)
    {
        using var response = await http.GetAsync($"api/v1/query?query={Uri.EscapeDataString(promql)}", cancellationToken);
        response.EnsureSuccessStatusCode();
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));
        var series = new List<(IReadOnlyDictionary<string, string>, double)>();
        foreach (var item in json.RootElement.GetProperty("data").GetProperty("result").EnumerateArray())
        {
            if (double.TryParse(item.GetProperty("value")[1].GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var value) && double.IsFinite(value))
            {
                series.Add((item.GetProperty("metric").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString() ?? ""), value));
            }
        }

        return series;
    }
}
