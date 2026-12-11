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
