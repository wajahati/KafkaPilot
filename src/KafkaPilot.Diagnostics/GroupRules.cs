using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

internal sealed class ConsumerGroupInactive : RuleBase
{
    public override string Id => "ConsumerGroupInactive";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        // An unknown state (new rebalance protocol) says nothing about membership.
        if (c.Group is not { State: not GroupState.Unknown } group)
        {
            yield break;
        }

        if (group.State is not (GroupState.Empty or GroupState.Dead) && group.Members.Count > 0)
        {
            yield break;
        }

        var lag = c.Lag?.TotalLag;
        var growing = c.Trend?.Direction == TrendDirection.Growing;
        var severity = lag > 0 && growing ? Severity.Critical : lag > 0 ? Severity.Warning : Severity.Info;
        List<string> missing = [];
        if (lag is null)
        {
            missing.Add("Lag is unknown, so the impact of the missing consumers cannot be sized.");
        }

        if (c.Metrics is null)
        {
            missing.Add("Application metrics: without them a crashed consumer cannot be told from one that was stopped on purpose.");
        }

        yield return Finding(c, severity, FindingKind.ConfirmedObservation,
            $"Consumer group '{group.GroupId}' has no active members (state {group.State}).",
            [Kafka(c, "state", group.State.ToString()), Kafka(c, "members", group.Members.Count.ToString()), Kafka(c, "total lag", lag?.ToString() ?? "unknown")],
            "The broker reports the group without members, so no application is consuming for it right now. Severity rises with lag and with evidence that lag is growing.",
            missing,
            ["Check whether the consumer application is running and can reach the cluster (process or orchestrator status, application logs).",
             "If it was stopped on purpose, no action is needed; otherwise restart it."],
            ["describe_consumer_group shows state Stable and at least one member.", "analyze_consumer_lag shows lag falling."]);
    }
}

internal sealed class ConsumerLagIncreasing : RuleBase
{
    public override string Id => "ConsumerLagIncreasing";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.Trend is not { Direction: TrendDirection.Growing } trend)
        {
            yield break;
        }

        List<string> missing = [];
        if (c.Lag is { } lag && lag.KnownPartitions < lag.Partitions.Count)
        {
            missing.Add($"{lag.Partitions.Count - lag.KnownPartitions} partition(s) have unknown lag, so real growth may be larger.");
        }

        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"Total lag is growing by {Rate(trend.LagGrowthPerSecond!.Value)}.",
            [History(c, "lag growth", Rate(trend.LagGrowthPerSecond.Value)),
             History(c, "moving average lag", N(trend.MovingAverageLag ?? 0)),
             History(c, "snapshots", $"{trend.Samples} over {N(trend.Span.TotalSeconds)} s")],
            "Least-squares slope over the recorded snapshots since the last offset reset; it is a measurement, not a forecast.",
            missing,
            ["See ConsumerThroughputBelowIngress and the application metrics to find what limits consumption.",
             "If consumption cannot be sped up, add consumers (up to the partition count) or reduce the incoming rate."],
            ["get_consumer_lag_history shows growth at or below zero.", "analyze_consumer_lag shows total lag falling."]);
    }
}

internal sealed class ConsumerThroughputBelowIngress(DiagnosticOptions options) : RuleBase
{
    public override string Id => "ConsumerThroughputBelowIngress";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (!ConsumptionShort(c, options.ThroughputShortfall) || c.Trend is not { } trend)
        {
            yield break;
        }

        var evidence = new List<Evidence>
        {
            History(c, "ingress (offsets appended)", Rate(trend.IngressPerSecond!.Value)),
            History(c, "consumed (offsets committed)", Rate(trend.ConsumedPerSecond!.Value)),
        };
        List<string> missing = [];
        var where = "";
        if (c.Metrics is { } m)
        {
            AddIfPresent(c, evidence, m.ProcessedPerSecond, "processed by the application", Rate);
            AddIfPresent(c, evidence, m.ProcessingLatencyP95, "p95 processing latency", Latency);
            AddIfPresent(c, evidence, m.DependencyLatencyP95, "p95 dependency latency", Latency);
            if (m.ProcessingLatencyP95 is { } processing && m.DependencyLatencyP95 is { } dependency)
            {
                where = dependency.TotalMilliseconds < processing.TotalMilliseconds * options.DependencyShare
                    ? " Most processing time is spent in the application itself, not in its dependency."
                    : " Much of the processing time is spent waiting on a dependency.";
            }
            else
            {
                missing.Add("Dependency latency: needed to tell slow application code from a slow dependency.");
            }
        }
        else
        {
            missing.Add("Application metrics (throughput, processing and dependency latency): needed to tell where time is spent.");
        }

        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"Consumption ({Rate(trend.ConsumedPerSecond.Value)}) is below the incoming rate ({Rate(trend.IngressPerSecond.Value)}); the backlog cannot drain at this rate.",
            evidence,
            "Both rates are measured from offsets over the same window. Consumption comes from commits, so it moves in steps of the commit interval." + where,
            missing,
            ["Find what limits one consumer: processing time per record, a downstream call, or too few consumers for the partitions.",
             "Add consumers up to the number of partitions, or increase per-consumer parallelism."],
            ["Consumed rate is at or above ingress in get_consumer_lag_history.", "Estimated drain time becomes available and total lag falls."]);
    }

    private static void AddIfPresent<T>(DiagnosticContext c, List<Evidence> evidence, T? value, string name, Func<T, string> format)
        where T : struct
    {
        if (value is { } v)
        {
            evidence.Add(App(c, name, format(v)));
        }
    }
}

internal sealed class PartitionLagImbalance(DiagnosticOptions options) : RuleBase
{
    public override string Id => "PartitionLagImbalance";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        var known = c.Lag?.Partitions.Where(p => p.Lag is not null).ToList() ?? [];
        if (known.Count < 2)
        {
            yield break;
        }

        var top = known.MaxBy(p => p.Lag)!;
        var median = Median(known.Select(p => (double)p.Lag!.Value));
        var ratio = top.Lag!.Value / Math.Max(median, 1);
        if (top.Lag < options.MinLagForImbalance || ratio < options.ImbalanceRatio)
        {
            yield break;
        }

        var evidence = new List<Evidence>
        {
            Kafka(c, "most lagging partition", $"{Tp(top.Offsets.Id)} lag {top.Lag}"),
            Kafka(c, "median partition lag", N(median)),
            Kafka(c, "ratio", N(ratio)),
        };
        List<string> missing = [];
        var inference = "";
        var rates = c.Trend?.Partitions;
        if (rates is { Count: > 1 } && rates.FirstOrDefault(r => r.Id == top.Offsets.Id) is { } topRate)
        {
            var medianIngress = Median(rates.Select(r => r.IngressPerSecond));
            evidence.Add(History(c, $"ingress of {Tp(top.Offsets.Id)}", Rate(topRate.IngressPerSecond)));
            evidence.Add(History(c, "median partition ingress", Rate(medianIngress)));
            inference = medianIngress > 0 && topRate.IngressPerSecond >= options.HotPartitionIngressRatio * medianIngress
                ? " Inference: that partition also receives far more traffic than the others, which is consistent with a hot key."
                : " Its ingress is not unusual, which points at the consumer that owns the partition and not at traffic skew.";
        }
        else
        {
            missing.Add("Per-partition ingress (needs lag history): needed to tell a hot key from a slow or stuck consumer.");
        }

        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"Lag is concentrated on {Tp(top.Offsets.Id)}: {top.Lag} against a median of {N(median)}.",
            evidence,
            "Observed from per-partition lag at collection time." + inference,
            missing,
            ["Look at the key distribution of the topic and at which member owns the busy partition (describe_consumer_group).",
             "If traffic is skewed, change the partitioning key; if one member is slow, inspect that consumer."],
            ["Per-partition lag evens out in analyze_consumer_lag.", "Partition ingress is within the configured ratio of the median."]);
    }

    private static double Median(IEnumerable<double> values)
    {
        var sorted = values.Order().ToList();
        return sorted.Count % 2 == 1 ? sorted[sorted.Count / 2] : (sorted[sorted.Count / 2 - 1] + sorted[sorted.Count / 2]) / 2;
    }
}

internal sealed class FrequentConsumerRebalances(DiagnosticOptions options) : RuleBase
{
    public override string Id => "FrequentConsumerRebalances";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.Metrics?.Rebalances is not { } count || count < options.RebalanceCountThreshold)
        {
            yield break;
        }

        yield return Finding(c, Severity.Warning, FindingKind.ConfirmedObservation,
            $"The group rebalanced about {N(count)} times in the last {N(c.MetricsWindow.TotalMinutes)} minutes.",
            [App(c, "partition assignments received", N(count)), App(c, "window", $"{N(c.MetricsWindow.TotalMinutes)} min")],
            "Counted by the application each time it is assigned partitions; a restarted consumer counts too.",
            ["Which member caused each rebalance (broker group coordinator logs)."],
            ["Check for consumers that crash or restart, processing that exceeds max.poll.interval.ms, and session timeouts that are too short.",
             "During a rebalance consumption pauses, so frequent ones also grow lag."],
            ["The rebalance count stays below the threshold over a comparable window."]);
    }
}

internal sealed class ConsumerProcessingErrors(DiagnosticOptions options) : RuleBase
{
    public override string Id => "ConsumerProcessingErrors";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.Metrics?.FailuresPerSecond is not { } failures || failures <= 0)
        {
            yield break;
        }

        var m = c.Metrics;
        var evidence = new List<Evidence> { App(c, "failed attempts", Rate(failures)) };
        List<string> missing = ["Exception types: analyze_message_failures reads them from a dead-letter topic's record headers."];
        var severity = Severity.Warning;
        var share = "";
        if (m.ProcessedPerSecond is { } processed)
        {
            var ratio = failures / (failures + processed);
            evidence.Add(App(c, "succeeded", Rate(processed)));
            evidence.Add(App(c, "failed share of attempts", $"{N(ratio * 100)}%"));
            severity = ratio >= options.ErrorRatioCritical ? Severity.Critical : ratio >= options.ErrorRatioWarning ? Severity.Warning : Severity.Info;
            share = $" ({N(ratio * 100)}% of attempts)";
        }
        else
        {
            missing.Add("Success rate: needed to size failures against successful processing.");
        }

        if (m.RetriesPerSecond is { } retries)
        {
            evidence.Add(App(c, "retries", Rate(retries)));
        }

        yield return Finding(c, severity, FindingKind.ConfirmedObservation,
            $"The application reports failed processing at {Rate(failures)}{share}.",
            evidence,
            "Reported by the application itself, not derived from Kafka. Retries multiply the work done per record.",
            missing,
            ["Group failures by error type in the application metrics (label error_type) and read the application logs for the dominant one.",
             "Check the dead-letter topic for records that exhausted their retries."],
            ["The failure rate drops to zero or to the expected baseline.", "Dead-letter topic stops growing."]);
    }
}

internal sealed class PossibleDownstreamDependencyBottleneck(DiagnosticOptions options) : RuleBase
{
    public override string Id => "PossibleDownstreamDependencyBottleneck";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        if (c.Metrics is not { ProcessingLatencyP95: { } processing, DependencyLatencyP95: { } dependency }
            || processing <= TimeSpan.Zero
            || !(ConsumptionShort(c, options.ThroughputShortfall) || c.Trend?.Direction == TrendDirection.Growing))
        {
            yield break;
        }

        var share = dependency / processing;
        if (share < options.DependencyShare)
        {
            yield break;
        }

        yield return Finding(c, Severity.Warning, FindingKind.InferredExplanation,
            $"A downstream dependency may be limiting the consumer: it accounts for {N(share * 100)}% of p95 processing time.",
            [App(c, "p95 processing latency", Latency(processing)), App(c, "p95 dependency latency", Latency(dependency)),
             History(c, "consumption below ingress or lag growing", "yes")],
            "Inference: the dependency takes most of the time per record while the group falls behind. This is consistent with a dependency bottleneck but does not prove it.",
            ["Which dependency, and what it was doing (needs traces; not collected yet)."],
            ["Check the health, saturation and timeouts of the database or service the consumer calls, and its connection pool.",
             "If the dependency is healthy, look at how the consumer calls it (serial calls, no batching)."],
            ["Dependency latency falls and consumption recovers to at least the incoming rate."]);
    }
}

internal sealed class DeadLettersAccumulating(DiagnosticOptions options) : RuleBase
{
    public override string Id => "DeadLettersAccumulating";

    public override IEnumerable<DiagnosticFinding> Evaluate(DiagnosticContext c)
    {
        foreach (var dead in (c.DeadLetters ?? []).Where(d => d.RecordsInWindow > 0).OrderBy(d => d.Topic, StringComparer.Ordinal))
        {
            var window = $"{N(c.MetricsWindow.TotalMinutes)} min";
            yield return Finding(c, dead.RecordsInWindow >= options.DeadLetterRecordsWarning ? Severity.Warning : Severity.Info, FindingKind.ConfirmedObservation,
                $"{N(dead.RecordsInWindow)} record(s) were added to the dead-letter topic '{dead.Topic}' in the last {window}.",
                [Kafka(c, $"records added to {dead.Topic}", N(dead.RecordsInWindow)), Kafka(c, $"records retained in {dead.Topic}", N(dead.RetainedRecords)), Kafka(c, "window", window)],
                $"Counted from the topic's offsets by record timestamp (the first offset at or after the start of the window up to the end), so a producer that sets old timestamps shifts the count. " +
                $"That '{dead.Topic}' belongs to '{dead.SourceTopic}' is assumed from its name, not recorded by Kafka.",
                ["Error types: analyze_message_failures reads them from the record headers (the topic must be on the message allow-list).",
                 "Whether the consumer is still failing now: needs application metrics (see ConsumerProcessingErrors)."],
                [$"Run analyze_message_failures on '{dead.Topic}' for the error types, and fix the dominant cause.",
                 "Decide whether the dead-lettered records must be replayed once the cause is fixed."],
                [$"No new records arrive in '{dead.Topic}' over a comparable window."]);
        }
    }
}
