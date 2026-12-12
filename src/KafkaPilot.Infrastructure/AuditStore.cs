using Microsoft.EntityFrameworkCore;

namespace KafkaPilot.Infrastructure;

/// <summary>One tool call, as recorded for audit. Arguments are sanitised before they get here.</summary>
public sealed class AuditLogRow
{
    public long Id { get; set; }
    public DateTimeOffset OccurredAt { get; set; }
    public required string Cluster { get; set; }
    public required string Caller { get; set; }
    public required string Tool { get; set; }
    public required string ArgumentsJson { get; set; }
    public required string Outcome { get; set; }
    public long DurationMs { get; set; }
    public string? Detail { get; set; }
}

/// <summary>Writes and prunes the audit trail in KafkaPilot's own database.</summary>
public sealed class AuditStore(IDbContextFactory<HistoryDbContext> contexts)
{
    private readonly Lazy<Task> _warmUp = new(() => contexts.WarmUpAuditAsync());

    /// <summary>
    /// Does the slow one-time work (building the model, connecting, compiling the insert) once per process, by writing a
    /// row inside a transaction that is rolled back. Without it the first real write takes over a second on a fast
    /// machine and much longer on a loaded one, which is longer than a tool call may wait for it.
    /// </summary>
    public Task WarmUpAsync() => _warmUp.Value;

    /// <summary>Records one tool call.</summary>
    public async Task WriteAsync(AuditLogRow row, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        db.AuditLogs.Add(row);
        await db.SaveChangesAsync(cancellationToken);
    }

    /// <summary>Deletes entries older than <paramref name="cutoff"/>.</summary>
    public async Task<int> PruneAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        var before = cutoff.ToUniversalTime();
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.AuditLogs.Where(r => r.OccurredAt < before).ExecuteDeleteAsync(cancellationToken);
    }
}

internal static class AuditWarmUp
{
    public static async Task WarmUpAuditAsync(this IDbContextFactory<HistoryDbContext> contexts)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await using var db = await contexts.CreateDbContextAsync(timeout.Token);
        await using var transaction = await db.Database.BeginTransactionAsync(timeout.Token);
        db.AuditLogs.Add(new AuditLogRow
        {
            OccurredAt = DateTimeOffset.UtcNow,
            Cluster = "(warm-up)",
            Caller = "(warm-up)",
            Tool = "(warm-up)",
            ArgumentsJson = "{}",
            Outcome = "ok",
        });
        await db.SaveChangesAsync(timeout.Token);
        await transaction.RollbackAsync(timeout.Token);
    }
}
