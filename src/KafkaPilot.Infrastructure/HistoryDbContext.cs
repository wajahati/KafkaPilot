using KafkaPilot.Core;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace KafkaPilot.Infrastructure;

/// <summary>One partition of one lag snapshot. Offsets only; lag is derived when read.</summary>
public sealed class LagSnapshotRow
{
    public long Id { get; set; }
    public required string Cluster { get; set; }
    public required string GroupId { get; set; }
    public required string Topic { get; set; }
    public int Partition { get; set; }
    public EndOffsetBasis Basis { get; set; }
    public long? Committed { get; set; }
    public long? LogStart { get; set; }
    public long? End { get; set; }
    public DateTimeOffset CapturedAt { get; set; }
}

/// <summary>One diagnostic run over a consumer group or the cluster.</summary>
public sealed class DiagnosticRunRow
{
    public long Id { get; set; }
    public required string Cluster { get; set; }
    public required string ScopeKind { get; set; }
    public string? ScopeName { get; set; }
    public DateTimeOffset CollectedAt { get; set; }
    public string? MaxSeverity { get; set; }
    public int FindingCount { get; set; }
    public required string GapsJson { get; set; }
    public List<DiagnosticFindingRow> Findings { get; set; } = [];
    public IncidentReportRow? Report { get; set; }
}

/// <summary>One finding of a run. Lists are stored as JSON.</summary>
public sealed class DiagnosticFindingRow
{
    public long Id { get; set; }
    public long RunId { get; set; }
    public required string RuleId { get; set; }
    public required string Severity { get; set; }
    public required string Kind { get; set; }
    public required string Description { get; set; }
    public required string EvidenceJson { get; set; }
    public required string ConfidenceRationale { get; set; }
    public required string MissingEvidenceJson { get; set; }
    public required string ActionsJson { get; set; }
    public required string VerificationJson { get; set; }
    public DateTimeOffset Timestamp { get; set; }
}

/// <summary>A generated incident report, as Markdown and as the structured JSON that produced it.</summary>
public sealed class IncidentReportRow
{
    public long Id { get; set; }
    public long RunId { get; set; }
    public required string Title { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public required string Markdown { get; set; }
    public required string ReportJson { get; set; }
}

/// <summary>KafkaPilot's own database.</summary>
public sealed class HistoryDbContext(DbContextOptions<HistoryDbContext> options) : DbContext(options)
{
    public DbSet<LagSnapshotRow> LagSnapshots => Set<LagSnapshotRow>();
    public DbSet<DiagnosticRunRow> DiagnosticRuns => Set<DiagnosticRunRow>();
    public DbSet<DiagnosticFindingRow> DiagnosticFindings => Set<DiagnosticFindingRow>();
    public DbSet<IncidentReportRow> IncidentReports => Set<IncidentReportRow>();
    public DbSet<AuditLogRow> AuditLogs => Set<AuditLogRow>();
    public DbSet<ApprovalRow> Approvals => Set<ApprovalRow>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var table = modelBuilder.Entity<LagSnapshotRow>();
        table.ToTable("consumer_lag_snapshots");
        table.Property(r => r.Id).HasColumnName("id");
        table.Property(r => r.Cluster).HasColumnName("cluster").HasMaxLength(100);
        table.Property(r => r.GroupId).HasColumnName("group_id").HasMaxLength(255);
        table.Property(r => r.Topic).HasColumnName("topic").HasMaxLength(249);
        table.Property(r => r.Partition).HasColumnName("partition");
        table.Property(r => r.Basis).HasColumnName("basis").HasConversion<string>().HasMaxLength(20);
        table.Property(r => r.Committed).HasColumnName("committed_offset");
        table.Property(r => r.LogStart).HasColumnName("log_start_offset");
        table.Property(r => r.End).HasColumnName("end_offset");
        table.Property(r => r.CapturedAt).HasColumnName("captured_at");
        table.HasIndex(r => new { r.Cluster, r.GroupId, r.CapturedAt });
        table.HasIndex(r => r.CapturedAt); // retention deletes

        var run = modelBuilder.Entity<DiagnosticRunRow>();
        run.ToTable("diagnostic_runs");
        run.Property(r => r.Id).HasColumnName("id");
        run.Property(r => r.Cluster).HasColumnName("cluster").HasMaxLength(100);
        run.Property(r => r.ScopeKind).HasColumnName("scope_kind").HasMaxLength(20);
        run.Property(r => r.ScopeName).HasColumnName("scope_name").HasMaxLength(255);
        run.Property(r => r.CollectedAt).HasColumnName("collected_at");
        run.Property(r => r.MaxSeverity).HasColumnName("max_severity").HasMaxLength(20);
        run.Property(r => r.FindingCount).HasColumnName("finding_count");
        run.Property(r => r.GapsJson).HasColumnName("evidence_gaps").HasColumnType("jsonb");
        run.HasIndex(r => new { r.Cluster, r.ScopeKind, r.ScopeName, r.CollectedAt });
        run.HasIndex(r => r.CollectedAt);
        run.HasMany(r => r.Findings).WithOne().HasForeignKey(f => f.RunId).OnDelete(DeleteBehavior.Cascade);
        run.HasOne(r => r.Report).WithOne().HasForeignKey<IncidentReportRow>(r => r.RunId).OnDelete(DeleteBehavior.Cascade);

        var finding = modelBuilder.Entity<DiagnosticFindingRow>();
        finding.ToTable("diagnostic_findings");
        finding.Property(f => f.Id).HasColumnName("id");
        finding.Property(f => f.RunId).HasColumnName("run_id");
        finding.Property(f => f.RuleId).HasColumnName("rule_id").HasMaxLength(100);
        finding.Property(f => f.Severity).HasColumnName("severity").HasMaxLength(20);
        finding.Property(f => f.Kind).HasColumnName("kind").HasMaxLength(30);
        finding.Property(f => f.Description).HasColumnName("description");
        finding.Property(f => f.EvidenceJson).HasColumnName("evidence").HasColumnType("jsonb");
        finding.Property(f => f.ConfidenceRationale).HasColumnName("confidence_rationale");
        finding.Property(f => f.MissingEvidenceJson).HasColumnName("missing_evidence").HasColumnType("jsonb");
        finding.Property(f => f.ActionsJson).HasColumnName("recommended_actions").HasColumnType("jsonb");
        finding.Property(f => f.VerificationJson).HasColumnName("verification_steps").HasColumnType("jsonb");
        finding.Property(f => f.Timestamp).HasColumnName("timestamp");
        finding.HasIndex(f => f.RunId);

        var approval = modelBuilder.Entity<ApprovalRow>();
        approval.ToTable("approval_requests");
        approval.HasKey(a => a.Id);
        approval.Property(a => a.Id).HasColumnName("id");
        approval.Property(a => a.Cluster).HasColumnName("cluster").HasMaxLength(100);
        approval.Property(a => a.Tool).HasColumnName("tool").HasMaxLength(100);
        approval.Property(a => a.ParametersJson).HasColumnName("parameters").HasColumnType("jsonb");
        approval.Property(a => a.ParametersHash).HasColumnName("parameters_hash").HasMaxLength(64);
        approval.Property(a => a.Summary).HasColumnName("summary");
        approval.Property(a => a.RequestedBy).HasColumnName("requested_by").HasMaxLength(100);
        approval.Property(a => a.RequestedAt).HasColumnName("requested_at");
        approval.Property(a => a.ExpiresAt).HasColumnName("expires_at");
        approval.Property(a => a.Status).HasColumnName("status").HasMaxLength(20);
        approval.Property(a => a.DecidedBy).HasColumnName("decided_by").HasMaxLength(100);
        approval.Property(a => a.DecidedAt).HasColumnName("decided_at");
        approval.Property(a => a.ExecutedAt).HasColumnName("executed_at");
        approval.Property(a => a.Result).HasColumnName("result");
        approval.HasIndex(a => new { a.Cluster, a.Status, a.RequestedAt });

        var audit = modelBuilder.Entity<AuditLogRow>();
        audit.ToTable("audit_logs");
        audit.Property(a => a.Id).HasColumnName("id");
        audit.Property(a => a.OccurredAt).HasColumnName("occurred_at");
        audit.Property(a => a.Cluster).HasColumnName("cluster").HasMaxLength(100);
        audit.Property(a => a.Caller).HasColumnName("caller").HasMaxLength(100);
        audit.Property(a => a.Tool).HasColumnName("tool").HasMaxLength(100);
        audit.Property(a => a.ArgumentsJson).HasColumnName("arguments").HasColumnType("jsonb");
        audit.Property(a => a.Outcome).HasColumnName("outcome").HasMaxLength(20);
        audit.Property(a => a.DurationMs).HasColumnName("duration_ms");
        audit.Property(a => a.Detail).HasColumnName("detail");
        audit.HasIndex(a => a.OccurredAt);
        audit.HasIndex(a => new { a.Tool, a.OccurredAt });

        var report = modelBuilder.Entity<IncidentReportRow>();
        report.ToTable("incident_reports");
        report.Property(r => r.Id).HasColumnName("id");
        report.Property(r => r.RunId).HasColumnName("run_id");
        report.Property(r => r.Title).HasColumnName("title").HasMaxLength(300);
        report.Property(r => r.CreatedAt).HasColumnName("created_at");
        report.Property(r => r.Markdown).HasColumnName("markdown");
        report.Property(r => r.ReportJson).HasColumnName("report").HasColumnType("jsonb");
        report.HasIndex(r => r.RunId).IsUnique();
        report.HasIndex(r => r.CreatedAt);
    }
}

/// <summary>Used only by "dotnet ef" to generate migrations; it never connects.</summary>
internal sealed class HistoryDbContextDesignFactory : IDesignTimeDbContextFactory<HistoryDbContext>
{
    public HistoryDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<HistoryDbContext>().UseNpgsql("Host=localhost;Database=kafkapilot").Options);
}
