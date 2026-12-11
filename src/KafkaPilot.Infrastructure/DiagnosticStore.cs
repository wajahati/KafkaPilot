using System.Text.Json;
using KafkaPilot.Core;
using Microsoft.EntityFrameworkCore;

namespace KafkaPilot.Infrastructure;

/// <summary>Persists diagnostic runs, their findings and generated incident reports.</summary>
public sealed class DiagnosticStore(IDbContextFactory<HistoryDbContext> contexts)
{
    /// <summary>A report to save with its run.</summary>
    public sealed record ReportToStore(string Title, string Markdown, string Json);

    /// <summary>Saves a run and, when given, its incident report. Returns their database ids.</summary>
    public async Task<(long RunId, long? ReportId)> SaveAsync(
        string cluster, DiagnosticReport report, ReportToStore? incident, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var run = new DiagnosticRunRow
        {
            Cluster = cluster,
            ScopeKind = report.Scope,
            ScopeName = report.Name,
            CollectedAt = report.CollectedAt.ToUniversalTime(),
            MaxSeverity = report.Findings.Count == 0 ? null : report.Findings.Max(f => f.Severity).ToString(),
            FindingCount = report.Findings.Count,
            GapsJson = JsonSerializer.Serialize(report.EvidenceGaps),
            Findings = [.. report.Findings.Select(f => new DiagnosticFindingRow
            {
                RuleId = f.RuleId,
                Severity = f.Severity.ToString(),
                Kind = f.Kind.ToString(),
                Description = f.Description,
                EvidenceJson = JsonSerializer.Serialize(f.Evidence),
                ConfidenceRationale = f.ConfidenceRationale,
                MissingEvidenceJson = JsonSerializer.Serialize(f.MissingEvidence),
                ActionsJson = JsonSerializer.Serialize(f.RecommendedActions),
                VerificationJson = JsonSerializer.Serialize(f.VerificationSteps),
                Timestamp = f.Timestamp.ToUniversalTime(),
            })],
            Report = incident is null
                ? null
                : new IncidentReportRow
                {
                    Title = incident.Title,
                    CreatedAt = report.CollectedAt.ToUniversalTime(),
                    Markdown = incident.Markdown,
                    ReportJson = incident.Json,
                },
        };
        db.DiagnosticRuns.Add(run);
        await db.SaveChangesAsync(cancellationToken);
        return (run.Id, run.Report?.Id);
    }

    /// <summary>A saved run, without its findings.</summary>
    public sealed record RunSummary(long Id, string ScopeKind, string? ScopeName, DateTimeOffset CollectedAt, string? MaxSeverity, int FindingCount, IReadOnlyList<string> RuleIds, long? ReportId);

    /// <summary>The most recent runs of a cluster, newest first.</summary>
    public async Task<IReadOnlyList<RunSummary>> LatestAsync(string cluster, int count, CancellationToken cancellationToken)
    {
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        var runs = await db.DiagnosticRuns.AsNoTracking().Where(r => r.Cluster == cluster)
            .OrderByDescending(r => r.CollectedAt).ThenByDescending(r => r.Id).Take(count)
            .Select(r => new { r.Id, r.ScopeKind, r.ScopeName, r.CollectedAt, r.MaxSeverity, r.FindingCount, Rules = r.Findings.Select(f => f.RuleId).ToList(), ReportId = r.Report == null ? (long?)null : r.Report.Id })
            .ToListAsync(cancellationToken);
        return [.. runs.Select(r => new RunSummary(r.Id, r.ScopeKind, r.ScopeName, r.CollectedAt, r.MaxSeverity, r.FindingCount, r.Rules, r.ReportId))];
    }

    /// <summary>Deletes runs older than <paramref name="cutoff"/>; findings and reports go with them.</summary>
    public async Task<int> PruneAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        var before = cutoff.ToUniversalTime();
        await using var db = await contexts.CreateDbContextAsync(cancellationToken);
        return await db.DiagnosticRuns.Where(r => r.CollectedAt < before).ExecuteDeleteAsync(cancellationToken);
    }
}
