using System.Globalization;
using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>Shared construction of findings and evidence.</summary>
internal abstract class RuleBase : IDiagnosticRule
{
    public abstract string Id { get; }

    public abstract IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext context);

    protected DiagnosticFinding Finding(
        DiagnosticContext c, Severity severity, FindingKind kind, string description, IEnumerable<Evidence> evidence,
        string rationale, IEnumerable<string> missing, IEnumerable<string> actions, IEnumerable<string> verification) =>
        new(Id, severity, kind, description, [.. evidence], rationale, [.. missing], [.. actions], [.. verification], c.CollectedAt);

    protected static Evidence Kafka(DiagnosticContext c, string name, string value) => new("kafka-admin", name, value, c.CollectedAt);

    protected static Evidence History(DiagnosticContext c, string name, string value) => new("lag-history", name, value, c.CollectedAt);

    protected static Evidence App(DiagnosticContext c, string name, string value) => new("application-metrics", name, value, c.CollectedAt);

    protected static Evidence Broker(DiagnosticContext c, string name, string value) => new("broker-metrics", name, value, c.CollectedAt);

    protected static string N(double value) => value.ToString("0.##", CultureInfo.InvariantCulture);

    protected static string Rate(double value) => $"{N(value)}/s";

    protected static string Latency(TimeSpan value) => $"{N(value.TotalMilliseconds)} ms";

    protected static string Tp(TopicPartitionId id) => $"{id.Topic}[{id.Partition}]";

    /// <summary>Consumption is measurably below ingress over the trend window.</summary>
    protected static bool ConsumptionShort(DiagnosticContext c, double shortfall) =>
        c.Trend is { IngressPerSecond: > 0, ConsumedPerSecond: { } consumed, IngressPerSecond: { } ingress }
        && consumed < ingress * (1 - shortfall);

    protected static IEnumerable<string> Capped(IEnumerable<string> items, int max = 10)
    {
        var list = items.ToList();
        return list.Count <= max ? list : [.. list.Take(max), $"... and {list.Count - max} more"];
    }
}
