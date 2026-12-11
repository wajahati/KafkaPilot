using System.Diagnostics;
using System.Threading.RateLimiting;
using Confluent.Kafka;
using KafkaPilot.Core;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Wraps every tool call: rate limit, audit record, and errors the caller can act on.</summary>
public sealed class ToolCallGuard(RateLimiter limiter, ILogger<ToolCallGuard> logger)
{
    public McpRequestHandler<CallToolRequestParams, CallToolResult> Wrap(McpRequestHandler<CallToolRequestParams, CallToolResult> next) =>
        async (request, cancellationToken) =>
        {
            var tool = request.Params?.Name;
            var arguments = request.Params?.Arguments;
            var started = Stopwatch.GetTimestamp();
            var outcome = "error";
            try
            {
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
                // Arguments are resource names only; no tool accepts credentials or payloads.
                logger.LogInformation("Tool call {Tool} {@Arguments} finished as {Outcome} in {ElapsedMs} ms",
                    tool, arguments?.ToDictionary(a => a.Key, a => a.Value.ToString()), outcome, (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
        };

    private static CallToolResult Error(string message) => new() { IsError = true, Content = [new TextContentBlock { Text = message }] };
}
