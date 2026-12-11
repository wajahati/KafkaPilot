using System.Globalization;
using System.Text.Json;
using KafkaPilot.Core;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// <see cref="IConsumerMetricsSource"/> over the Prometheus HTTP API. Expects the kafkapilot.* instruments
/// (see docs/metrics.md) labelled with consumer_group.
/// </summary>
public sealed class PrometheusMetricsSource(HttpClient http) : IConsumerMetricsSource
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

    // First sample of an instant vector; null when there is no series or the value is not a number.
    private async Task<double?> QueryAsync(string promql, CancellationToken cancellationToken)
    {
        using var response = await http.GetAsync($"api/v1/query?query={Uri.EscapeDataString(promql)}", cancellationToken);
        response.EnsureSuccessStatusCode();
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));
        var result = json.RootElement.GetProperty("data").GetProperty("result");
        return result.GetArrayLength() > 0
            && double.TryParse(result[0].GetProperty("value")[1].GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            && double.IsFinite(value)
                ? value
                : null;
    }
}
