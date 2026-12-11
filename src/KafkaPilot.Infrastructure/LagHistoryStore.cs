using KafkaPilot.Core;
using Microsoft.EntityFrameworkCore;

namespace KafkaPilot.Infrastructure;

/// <summary><see cref="ILagHistoryStore"/> on PostgreSQL.</summary>
public sealed class LagHistoryStore(IDbContextFactory<HistoryDbContext> contexts) : ILagHistoryStore
{
    /// <inheritdoc />
    public async Task SaveAsync(string cluster, GroupLag snapshot, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        db.LagSnapshots.AddRange(snapshot.Partitions.Select(p => new LagSnapshotRow
        {
            Cluster = cluster,
            GroupId = snapshot.GroupId,
            Topic = p.Offsets.Id.Topic,
            Partition = p.Offsets.Id.Partition,
            Basis = snapshot.Basis,
            Committed = p.Offsets.Committed,
            LogStart = p.Offsets.LogStart,
            End = p.Offsets.End,
            CapturedAt = snapshot.CapturedAt.ToUniversalTime(),
        }));
        await db.SaveChangesAsync(cancellationToken);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<GroupLag>> GetAsync(string cluster, string groupId, DateTimeOffset since, CancellationToken cancellationToken)
    {
        var from = since.ToUniversalTime();
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var rows = await db.LagSnapshots.AsNoTracking()
            .Where(r => r.Cluster == cluster && r.GroupId == groupId && r.CapturedAt >= from)
            .OrderBy(r => r.CapturedAt).ThenBy(r => r.Topic).ThenBy(r => r.Partition)
            .ToListAsync(cancellationToken);

        return [.. rows.GroupBy(r => (r.CapturedAt, r.Basis)).Select(s => new GroupLag(
            groupId,
            s.Key.Basis,
            [.. s.Select(r => PartitionLag.From(new(new(r.Topic, r.Partition), r.Committed, r.LogStart, r.End)))],
            s.Key.CapturedAt))];
    }

    /// <summary>Deletes snapshots older than <paramref name="cutoff"/> and returns how many rows went.</summary>
    public async Task<int> PruneAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        var before = cutoff.ToUniversalTime();
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.LagSnapshots.Where(r => r.CapturedAt < before).ExecuteDeleteAsync(cancellationToken);
    }
}
