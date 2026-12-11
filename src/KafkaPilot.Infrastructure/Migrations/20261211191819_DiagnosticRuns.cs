using System;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace KafkaPilot.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class DiagnosticRuns : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "diagnostic_runs",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    cluster = table.Column<string>(type: "character varying(100)", maxLength: 100, nullable: false),
                    scope_kind = table.Column<string>(type: "character varying(20)", maxLength: 20, nullable: false),
                    scope_name = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: true),
                    collected_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    max_severity = table.Column<string>(type: "character varying(20)", maxLength: 20, nullable: true),
                    finding_count = table.Column<int>(type: "integer", nullable: false),
                    evidence_gaps = table.Column<string>(type: "jsonb", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_diagnostic_runs", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "diagnostic_findings",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    run_id = table.Column<long>(type: "bigint", nullable: false),
                    rule_id = table.Column<string>(type: "character varying(100)", maxLength: 100, nullable: false),
                    severity = table.Column<string>(type: "character varying(20)", maxLength: 20, nullable: false),
                    kind = table.Column<string>(type: "character varying(30)", maxLength: 30, nullable: false),
                    description = table.Column<string>(type: "text", nullable: false),
                    evidence = table.Column<string>(type: "jsonb", nullable: false),
                    confidence_rationale = table.Column<string>(type: "text", nullable: false),
                    missing_evidence = table.Column<string>(type: "jsonb", nullable: false),
                    recommended_actions = table.Column<string>(type: "jsonb", nullable: false),
                    verification_steps = table.Column<string>(type: "jsonb", nullable: false),
                    timestamp = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_diagnostic_findings", x => x.id);
                    table.ForeignKey(
                        name: "FK_diagnostic_findings_diagnostic_runs_run_id",
                        column: x => x.run_id,
                        principalTable: "diagnostic_runs",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Cascade);
                });

            migrationBuilder.CreateTable(
                name: "incident_reports",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    run_id = table.Column<long>(type: "bigint", nullable: false),
                    title = table.Column<string>(type: "character varying(300)", maxLength: 300, nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    markdown = table.Column<string>(type: "text", nullable: false),
                    report = table.Column<string>(type: "jsonb", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_incident_reports", x => x.id);
                    table.ForeignKey(
                        name: "FK_incident_reports_diagnostic_runs_run_id",
                        column: x => x.run_id,
                        principalTable: "diagnostic_runs",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Cascade);
                });

            migrationBuilder.CreateIndex(
                name: "IX_diagnostic_findings_run_id",
                table: "diagnostic_findings",
                column: "run_id");

            migrationBuilder.CreateIndex(
                name: "IX_diagnostic_runs_cluster_scope_kind_scope_name_collected_at",
                table: "diagnostic_runs",
                columns: new[] { "cluster", "scope_kind", "scope_name", "collected_at" });

            migrationBuilder.CreateIndex(
                name: "IX_diagnostic_runs_collected_at",
                table: "diagnostic_runs",
                column: "collected_at");

            migrationBuilder.CreateIndex(
                name: "IX_incident_reports_created_at",
                table: "incident_reports",
                column: "created_at");

            migrationBuilder.CreateIndex(
                name: "IX_incident_reports_run_id",
                table: "incident_reports",
                column: "run_id",
                unique: true);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "diagnostic_findings");

            migrationBuilder.DropTable(
                name: "incident_reports");

            migrationBuilder.DropTable(
                name: "diagnostic_runs");
        }
    }
}
