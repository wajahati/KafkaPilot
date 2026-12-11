using Microsoft.EntityFrameworkCore;

namespace KafkaPilot.Infrastructure;

/// <summary>A request for a human to allow one specific change.</summary>
public sealed class ApprovalRow
{
    public Guid Id { get; set; }
    public required string Cluster { get; set; }
    public required string Tool { get; set; }
    public required string ParametersJson { get; set; }
    public required string ParametersHash { get; set; }
    public required string Summary { get; set; }
    public required string RequestedBy { get; set; }
    public DateTimeOffset RequestedAt { get; set; }
    public DateTimeOffset ExpiresAt { get; set; }
    public required string Status { get; set; }
    public string? DecidedBy { get; set; }
    public DateTimeOffset? DecidedAt { get; set; }
    public DateTimeOffset? ExecutedAt { get; set; }
    public string? Result { get; set; }
}

/// <summary>Lifecycle of an approval request. Only <see cref="Approved"/> can be claimed, and only once.</summary>
public static class ApprovalStatus
{
    /// <summary>Waiting for a human.</summary>
    public const string Pending = "Pending";
    /// <summary>A human allowed it.</summary>
    public const string Approved = "Approved";
    /// <summary>A human refused it.</summary>
    public const string Rejected = "Rejected";
    /// <summary>Taken by a caller for execution; cannot be taken again.</summary>
    public const string Claimed = "Claimed";
    /// <summary>The change ran.</summary>
    public const string Executed = "Executed";
    /// <summary>The change was attempted and failed; a new request is needed.</summary>
    public const string Failed = "Failed";
}

/// <summary>Outcome of an approval transition: success, or the reason it was refused.</summary>
public sealed record ApprovalResult(bool Ok, string? Reason = null);

/// <summary>
/// Stores approval requests. Every transition is a single conditional update, so two callers racing for the same
/// approval cannot both win, and an approval can never be used twice.
/// </summary>
public sealed class ApprovalStore(IDbContextFactory<HistoryDbContext> contexts)
{
    /// <summary>Records a pending request and returns its id.</summary>
    public async Task<Guid> CreateAsync(string cluster, string tool, string parametersJson, string parametersHash, string summary,
        string requestedBy, TimeSpan lifetime, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var row = new ApprovalRow
        {
            Id = Guid.NewGuid(), Cluster = cluster, Tool = tool, ParametersJson = parametersJson, ParametersHash = parametersHash, Summary = summary,
            RequestedBy = requestedBy, RequestedAt = now.ToUniversalTime(), ExpiresAt = (now + lifetime).ToUniversalTime(), Status = ApprovalStatus.Pending,
        };
        db.Approvals.Add(row);
        await db.SaveChangesAsync(cancellationToken);
        return row.Id;
    }

    /// <summary>One request, or null.</summary>
    public async Task<ApprovalRow?> GetAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.Approvals.AsNoTracking().FirstOrDefaultAsync(a => a.Id == id, cancellationToken);
    }

    /// <summary>Requests of a cluster, newest first, optionally of one status.</summary>
    public async Task<IReadOnlyList<ApprovalRow>> ListAsync(string cluster, string? status, int limit, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.Approvals.AsNoTracking().Where(a => a.Cluster == cluster && (status == null || a.Status == status))
            .OrderByDescending(a => a.RequestedAt).Take(limit).ToListAsync(cancellationToken);
    }

    /// <summary>Approves or rejects a pending, unexpired request. Nobody may decide their own request.</summary>
    public async Task<ApprovalResult> DecideAsync(Guid id, bool approve, string approver, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var when = now.ToUniversalTime();
        var newStatus = approve ? ApprovalStatus.Approved : ApprovalStatus.Rejected;
        var changed = await db.Approvals
            .Where(a => a.Id == id && a.Status == ApprovalStatus.Pending && a.ExpiresAt > when && a.RequestedBy != approver)
            .ExecuteUpdateAsync(s => s.SetProperty(a => a.Status, newStatus).SetProperty(a => a.DecidedBy, approver).SetProperty(a => a.DecidedAt, when), cancellationToken);
        if (changed == 1)
        {
            return new(true);
        }

        var row = await db.Approvals.AsNoTracking().FirstOrDefaultAsync(a => a.Id == id, cancellationToken);
        return new(false, row switch
        {
            null => "No such approval request.",
            { RequestedBy: var by } when by == approver => "The requester cannot decide their own request.",
            { Status: ApprovalStatus.Pending } when row.ExpiresAt <= when => "The request has expired.",
            _ => $"The request is {row.Status}, not Pending.",
        });
    }

    /// <summary>
    /// Takes an approved request for execution. Succeeds only when it is approved, unexpired, for this tool, for exactly
    /// these parameters, and requested by this caller; it can succeed once.
    /// </summary>
    public async Task<ApprovalResult> ClaimAsync(Guid id, string tool, string parametersHash, string requester, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var when = now.ToUniversalTime();
        var changed = await db.Approvals
            .Where(a => a.Id == id && a.Tool == tool && a.Status == ApprovalStatus.Approved && a.ExpiresAt > when && a.ParametersHash == parametersHash && a.RequestedBy == requester)
            .ExecuteUpdateAsync(s => s.SetProperty(a => a.Status, ApprovalStatus.Claimed), cancellationToken);
        if (changed == 1)
        {
            return new(true);
        }

        var row = await db.Approvals.AsNoTracking().FirstOrDefaultAsync(a => a.Id == id, cancellationToken);
        return new(false, row switch
        {
            null => "No such approval request.",
            _ when row.Tool != tool => $"This approval is for {row.Tool}, not {tool}.",
            _ when row.RequestedBy != requester => "This approval was requested by a different caller.",
            _ when row.Status == ApprovalStatus.Pending => "The request has not been approved yet.",
            _ when row.Status == ApprovalStatus.Rejected => "The request was rejected.",
            _ when row.Status is ApprovalStatus.Claimed or ApprovalStatus.Executed or ApprovalStatus.Failed => "This approval has already been used. Request a new one.",
            _ when row.ExpiresAt <= when => "The approval has expired. Request a new one.",
            _ when row.ParametersHash != parametersHash => "The parameters differ from what was approved. Request approval for these parameters.",
            _ => $"The request is {row.Status}.",
        });
    }

    /// <summary>Records how an execution ended.</summary>
    public async Task CompleteAsync(Guid id, bool success, string result, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var status = success ? ApprovalStatus.Executed : ApprovalStatus.Failed;
        var when = now.ToUniversalTime();
        await db.Approvals.Where(a => a.Id == id && a.Status == ApprovalStatus.Claimed)
            .ExecuteUpdateAsync(s => s.SetProperty(a => a.Status, status).SetProperty(a => a.ExecutedAt, when).SetProperty(a => a.Result, result), cancellationToken);
    }

    /// <summary>Deletes requests older than <paramref name="cutoff"/>.</summary>
    public async Task<int> PruneAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        var before = cutoff.ToUniversalTime();
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.Approvals.Where(a => a.RequestedAt < before).ExecuteDeleteAsync(cancellationToken);
    }
}
