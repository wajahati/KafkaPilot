using System.Diagnostics;
using System.Text.Json;
using System.Threading.RateLimiting;
using Confluent.Kafka;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Wraps every tool call: rate limit, audit record, and errors the caller can act on.</summary>
public sealed class ToolCallGuard(RateLimiter limiter, ToolPolicy policy, KafkaClusterOptions cluster, ILogger<ToolCallGuard> logger, AuditStore? audit = null)
{
    public McpRequestHandler<CallToolRequestParams, CallToolResult> Wrap(McpRequestHandler<CallToolRequestParams, CallToolResult> next) =>
        async (request, cancellationToken) =>
        {
            var tool = request.Params?.Name;
            var arguments = request.Params?.Arguments;
            var started = Stopwatch.GetTimestamp();
            var outcome = "error";
            string? detail = null;
            try
            {
                if (tool is null || !policy.IsAllowed(tool))
                {
                    outcome = "denied";
                    detail = policy.Explain(tool ?? "(none)");
                    return Error(detail);
                }

                using var lease = limiter.AttemptAcquire();
                if (!lease.IsAcquired)
                {
                    outcome = "rate_limited";
                    return Error("Rate limit exceeded; wait a few seconds and retry.");
                }

                var result = await next(request, cancellationToken);
                outcome = result.IsError == true ? "error" : "ok";
                return result;
            }
            catch (Exception e) when (e is ResourceNotFoundException or McpException)
            {
                return Error(e.Message);
            }
            catch (TimeoutException e)
            {
                return Error(e.Message);
            }
            catch (HttpRequestException e)
            {
                logger.LogWarning(e, "Metrics backend failed in {Tool}", tool);
                return Error("The metrics backend is unavailable.");
            }
            catch (KafkaException e)
            {
                logger.LogWarning(e, "Kafka request failed in {Tool}", tool);
                return Error($"Kafka request failed: {e.Error.Code}: {e.Error.Reason}");
            }
            catch (Exception e) when (e is System.Data.Common.DbException || e.InnerException is System.Data.Common.DbException)
            {
                // The driver message can include connection details, so it stays in the log.
                logger.LogWarning(e, "History database failed in {Tool}", tool);
                return Error("The history database is unavailable.");
            }
            finally
            {
                var sanitized = ArgumentSanitizer.Sanitize(arguments);
                var elapsedMs = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                logger.LogInformation("Tool call {Tool} {@Arguments} finished as {Outcome} in {ElapsedMs} ms", tool, sanitized, outcome, elapsedMs);
                await RecordAsync(tool ?? "(none)", sanitized, outcome, elapsedMs, detail);
            }
        };

    // The audit trail must not make a tool call fail, so database trouble is logged and swallowed.
    private async Task RecordAsync(string tool, Dictionary<string, string> arguments, string outcome, long elapsedMs, string? detail)
    {
        if (audit is null)
        {
            return;
        }

        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            await audit.WriteAsync(new AuditLogRow
            {
                OccurredAt = DateTimeOffset.UtcNow,
                Cluster = cluster.Name,
                Caller = "stdio",
                Tool = tool,
                ArgumentsJson = JsonSerializer.Serialize(arguments),
                Outcome = outcome,
                DurationMs = elapsedMs,
                Detail = detail,
            }, timeout.Token);
        }
        catch (Exception e)
        {
            logger.LogWarning(e, "Audit record for {Tool} could not be saved", tool);
        }
    }

    private static CallToolResult Error(string message) => new() { IsError = true, Content = [new TextContentBlock { Text = message }] };
}
