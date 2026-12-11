using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using ModelContextProtocol;

namespace KafkaPilot.McpServer;

/// <summary>The caller of the tool call being served, set by <see cref="ToolCallGuard"/> so tools need not parse the request.</summary>
public static class CurrentCaller
{
    private static readonly AsyncLocal<Caller?> Value = new();

    /// <summary>The caller, or the trusted stdio caller when none is set.</summary>
    public static Caller Get() => Value.Value ?? Caller.Stdio;

    /// <summary>Sets the caller for the current async flow and returns a handle that restores the previous one.</summary>
    public static IDisposable Set(Caller caller)
    {
        var previous = Value.Value;
        Value.Value = caller;
        return new Restore(previous);
    }

    private sealed class Restore(Caller? previous) : IDisposable
    {
        public void Dispose() => Value.Value = previous;
    }
}

/// <summary>Limits and settings for write operations. Bound from KafkaPilot:Writes.</summary>
public sealed class WriteOptions
{
    /// <summary>Topic names (comma-separated, * wildcard) that write tools may touch. Empty means none. Internal topics never.</summary>
    public string AllowedTopics { get; set; } = "";

    /// <summary>How long a request waits for a human before it expires.</summary>
    public TimeSpan ApprovalLifetime { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>Largest record value produce_message accepts, in bytes.</summary>
    public int MaxProduceBytes { get; set; } = 64 * 1024;

    /// <summary>Most partitions a topic may be created with or raised to.</summary>
    public int MaxPartitions { get; set; } = 64;

    /// <summary>Topic configuration keys alter_topic_config and create_topic may set, comma-separated. Anything else is refused.</summary>
    public string AllowedConfigKeys { get; set; } =
        "retention.ms,retention.bytes,max.message.bytes,segment.ms,segment.bytes,min.insync.replicas,compression.type";
}

/// <summary>What a write tool returns.</summary>
/// <param name="Status">"ApprovalRequired" (nothing was changed) or "Executed".</param>
/// <param name="ApprovalId">The request to approve, or the one that was used.</param>
/// <param name="Summary">Exactly what will change, or what changed.</param>
/// <param name="ExpiresAt">When an unapproved request lapses.</param>
/// <param name="NextStep">What to do next.</param>
/// <param name="Result">Outcome details after execution.</param>
public sealed record WriteResult(string Status, Guid? ApprovalId, string Summary, DateTimeOffset? ExpiresAt, string NextStep, string? Result);

/// <summary>
/// Makes every change a two-step affair. The first call validates and records a request and changes nothing; a human
/// approves it through a separate channel; the second call must repeat exactly the same parameters, and runs once.
/// </summary>
public sealed class ApprovalGate(WriteOptions options, KafkaClusterOptions cluster, TimeProvider clock, ApprovalStore? store = null)
{
    /// <summary>The same parameters always give the same text and hash, whatever order they were supplied in.</summary>
    public static (string Json, string Hash) Canonicalize(IDictionary<string, object?> parameters)
    {
        var json = JsonSerializer.Serialize(new SortedDictionary<string, object?>(parameters.ToDictionary(p => p.Key, p => p.Value), StringComparer.Ordinal), IncidentReport_JsonOptions);
        return (json, Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(json))));
    }

    private static readonly JsonSerializerOptions IncidentReport_JsonOptions = new() { WriteIndented = false };

    /// <summary>
    /// Runs the two-step flow. <paramref name="validate"/> checks the request against the current cluster state and returns
    /// the human-readable summary; it runs before a request is recorded and again before execution.
    /// </summary>
    public async Task<WriteResult> RunAsync(
        string tool, IDictionary<string, object?> parameters, string? approvalId,
        Func<CancellationToken, Task<string>> validate, Func<CancellationToken, Task<string>> execute, CancellationToken cancellationToken)
    {
        if (store is null)
        {
            throw new McpException("Write operations need the approval database: set KafkaPilot__Database__ConnectionString.");
        }

        var caller = CurrentCaller.Get().Name;
        var (json, hash) = Canonicalize(parameters);

        // A used approval is reported as used, not as whatever the changed cluster state would now say about the request.
        if (approvalId is not null && Guid.TryParse(approvalId, out var presented)
            && await store.GetAsync(presented, cancellationToken) is { Status: ApprovalStatus.Claimed or ApprovalStatus.Executed or ApprovalStatus.Failed })
        {
            throw new McpException("Not executed: This approval has already been used. Request a new one.");
        }

        var summary = await validate(cancellationToken);
        var now = clock.GetUtcNow();

        if (approvalId is null)
        {
            var id = await store.CreateAsync(cluster.Name, tool, json, hash, summary, caller, options.ApprovalLifetime, now, cancellationToken);
            return new("ApprovalRequired", id, summary, now + options.ApprovalLifetime,
                $"Nothing has been changed. A human must approve request {id} through the approvals API (POST /approvals/{id}/approve with an approver key). " +
                $"Then call {tool} again with the same parameters and approvalId={id}.", null);
        }

        if (!Guid.TryParse(approvalId, out var existing))
        {
            throw new McpException("approvalId must be the id returned by the first call.");
        }

        var claim = await store.ClaimAsync(existing, tool, hash, caller, now, cancellationToken);
        if (!claim.Ok)
        {
            throw new McpException($"Not executed: {claim.Reason}");
        }

        try
        {
            var result = await execute(cancellationToken);
            await store.CompleteAsync(existing, true, result, clock.GetUtcNow(), CancellationToken.None);
            return new("Executed", existing, summary, null, "Done. The approval cannot be used again.", result);
        }
        catch (Exception e)
        {
            await store.CompleteAsync(existing, false, e.Message, clock.GetUtcNow(), CancellationToken.None);
            throw;
        }
    }
}
