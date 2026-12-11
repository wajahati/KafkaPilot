using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using KafkaPilot.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaPilot.Infrastructure;

/// <summary>How often history is collected and how long it is kept.</summary>
public sealed class HistoryOptions
{
    /// <summary>Time between snapshots.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>Snapshots older than this are deleted.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);
}

/// <summary>Records a lag snapshot of every consumer group on a timer.</summary>
public sealed class LagCollector(
    IKafkaReader kafka,
    LagHistoryStore store,
    DiagnosticStore diagnostics,
    AuditStore audit,
    ApprovalStore approvals,
    KafkaClusterOptions cluster,
    HistoryOptions options,
    TimeProvider clock,
    ILogger<LagCollector> logger) : BackgroundService
{
    /// <summary>Name of the meter publishing recorded lag.</summary>
    public const string MeterName = "KafkaPilot";

    private static readonly ConcurrentDictionary<string, (GroupLag Lag, DateTimeOffset Expires)> Latest = new();

    // Partitions with unknown lag emit nothing, so a dashboard shows a gap and not a zero.
    private static readonly ObservableGauge<long> LagGauge = new Meter(MeterName).CreateObservableGauge(
        "kafkapilot.consumer.lag",
        // Expired entries are dropped, so a stalled collector leaves a gap and not a frozen line.
        () => Latest.Values.Where(v => v.Expires > DateTimeOffset.UtcNow).Select(v => v.Lag).SelectMany(s => s.Partitions.Where(p => p.Lag is not null).Select(p => new Measurement<long>(
            p.Lag!.Value,
            new("consumer_group", s.GroupId),
            new("topic", p.Offsets.Id.Topic),
            new("partition", p.Offsets.Id.Partition)))));

    private readonly DateTimeOffset _started = clock.GetUtcNow();
    private DateTimeOffset? _lastPass;

    // Three missed passes, with a floor so one slow request does not count.
    private TimeSpan StaleAfter => TimeSpan.FromSeconds(Math.Max(60, 3 * options.Interval.TotalSeconds));

    /// <summary>True while a pass has completed recently enough.</summary>
    public bool IsCurrent => clock.GetUtcNow() - (_lastPass ?? _started) <= StaleAfter;

    /// <summary>One pass over all groups. A failing group does not stop the others.</summary>
    public async Task CollectOnceAsync(CancellationToken cancellationToken)
    {
        // ponytail: one group after another; parallelise if a pass outlasts the interval.
        foreach (var groupId in await kafka.ListConsumerGroupsAsync(cancellationToken))
        {
            try
            {
                var offsets = await kafka.GetGroupOffsetsAsync(groupId, EndOffsetBasis.HighWatermark, cancellationToken);
                var snapshot = new GroupLag(groupId, EndOffsetBasis.HighWatermark, [.. offsets.Select(PartitionLag.From)], clock.GetUtcNow());
                await store.SaveAsync(cluster.Name, snapshot, cancellationToken);
                Latest[groupId] = (snapshot, DateTimeOffset.UtcNow + StaleAfter);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                Latest.TryRemove(groupId, out _);
                logger.LogWarning(e, "Could not record lag of group {GroupId}", groupId);
            }
        }

        await store.PruneAsync(clock.GetUtcNow() - options.Retention, cancellationToken);
        await diagnostics.PruneAsync(clock.GetUtcNow() - options.Retention, cancellationToken);
        await audit.PruneAsync(clock.GetUtcNow() - options.Retention, cancellationToken);
        await approvals.PruneAsync(clock.GetUtcNow() - options.Retention, cancellationToken);
        _lastPass = clock.GetUtcNow();
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(options.Interval, clock);
        do
        {
            try
            {
                await CollectOnceAsync(stoppingToken);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                logger.LogError(e, "Lag collection failed; retrying in {Interval}", options.Interval);
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }
}
