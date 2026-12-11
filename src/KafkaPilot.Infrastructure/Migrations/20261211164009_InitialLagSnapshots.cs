using System;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace KafkaPilot.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class InitialLagSnapshots : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "consumer_lag_snapshots",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    cluster = table.Column<string>(type: "character varying(100)", maxLength: 100, nullable: false),
                    group_id = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                    topic = table.Column<string>(type: "character varying(249)", maxLength: 249, nullable: false),
                    partition = table.Column<int>(type: "integer", nullable: false),
                    basis = table.Column<string>(type: "character varying(20)", maxLength: 20, nullable: false),
                    committed_offset = table.Column<long>(type: "bigint", nullable: true),
                    log_start_offset = table.Column<long>(type: "bigint", nullable: true),
                    end_offset = table.Column<long>(type: "bigint", nullable: true),
                    captured_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_consumer_lag_snapshots", x => x.id);
                });

            migrationBuilder.CreateIndex(
                name: "IX_consumer_lag_snapshots_captured_at",
                table: "consumer_lag_snapshots",
                column: "captured_at");

            migrationBuilder.CreateIndex(
                name: "IX_consumer_lag_snapshots_cluster_group_id_captured_at",
                table: "consumer_lag_snapshots",
                columns: new[] { "cluster", "group_id", "captured_at" });
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "consumer_lag_snapshots");
        }
    }
}
