using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace KafkaPilot.Core;

/// <summary>A record exactly as read from a partition. Never returned to callers: it goes through <see cref="MessageRedactor"/> first.</summary>
public sealed record RawMessage(TopicPartitionId Id, long Offset, DateTimeOffset? Timestamp, byte[]? Key, byte[]? Value, IReadOnlyList<RawHeader> Headers);

/// <summary>A record header.</summary>
public sealed record RawHeader(string Name, byte[]? Value);

/// <summary>Read-only access to message content. Implementations must never join a group or commit.</summary>
public interface IMessageReader
{
    /// <summary>
    /// Reads up to <paramref name="maxMessages"/> records from <paramref name="startOffset"/> and before <paramref name="endOffset"/>.
    /// Reading stops at the first of: enough records, the end offset, the size limit, or the timeout.
    /// </summary>
    Task<IReadOnlyList<RawMessage>> ReadAsync(string topic, int partition, long startOffset, long endOffset, int maxMessages, CancellationToken cancellationToken);
}

/// <summary>Limits and the topic allow-list for message access. Bound from KafkaPilot:Messages.</summary>
public sealed class MessageOptions
{
    /// <summary>Comma-separated topic names; * matches any characters. Empty means no topic may be read. Internal topics (__*) are never readable.</summary>
    public string AllowedTopics { get; set; } = "";

    /// <summary>Most records one call returns.</summary>
    public int MaxMessages { get; set; } = 20;

    /// <summary>Most records one search or failure analysis reads.</summary>
    public int MaxScan { get; set; } = 1000;

    /// <summary>Bytes of a key or value kept; the rest is cut.</summary>
    public int MaxValueBytes { get; set; } = 1024;

    /// <summary>Most bytes one call reads from the broker in total.</summary>
    public int MaxReadBytes { get; set; } = 2 * 1024 * 1024;
}

/// <summary>Decides which topics message tools may read.</summary>
public sealed class TopicAllowList(string patterns)
{
    private readonly Regex[] _patterns = [.. patterns.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        .Select(p => new Regex("^" + Regex.Escape(p).Replace("\\*", ".*") + "$", RegexOptions.CultureInvariant | RegexOptions.NonBacktracking))];

    /// <summary>True when an allow pattern matches and the topic is not internal.</summary>
    public bool IsAllowed(string topic) => !topic.StartsWith("__", StringComparison.Ordinal) && _patterns.Any(p => p.IsMatch(topic));
}

/// <summary>Content after redaction and truncation.</summary>
/// <param name="Text">What may be shown.</param>
/// <param name="Redactions">How many values were replaced.</param>
/// <param name="Truncated">Whether the original was longer than the limit.</param>
/// <param name="SizeBytes">Size of the original, before truncation.</param>
public sealed record RedactedText(string Text, int Redactions, bool Truncated, int SizeBytes);

/// <summary>
/// Removes values that look sensitive before message content leaves the server. It works on field names (JSON) and on
/// patterns (emails, card numbers that pass the Luhn check, JWTs, bearer tokens, AWS keys, private keys, SSN-like ids,
/// password-style assignments). It reduces risk; it cannot guarantee that no sensitive value survives.
/// </summary>
public sealed class MessageRedactor(MessageOptions options)
{
    private const string Mask = "[REDACTED]";

    private static readonly string[] SensitiveFields =
    [
        "password", "passwd", "pwd", "secret", "token", "apikey", "api_key", "api-key", "authorization", "auth", "credential", "credentials",
        "ssn", "cvv", "cvc", "pin", "cardnumber", "card_number", "creditcard", "accesskey", "privatekey", "private_key", "cookie",
    ];

    private static readonly (string Name, Regex Pattern)[] Patterns =
    [
        ("private key", Create(@"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)")),
        ("jwt", Create(@"\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*")),
        ("bearer token", Create(@"\b[Bb]earer\s+[A-Za-z0-9._~+/-]+=*")),
        ("aws key", Create(@"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
        ("assignment", Create(@"\b(?:password|passwd|pwd|secret|token|api[_-]?key|apikey|authorization)\b\s*[:=]\s*""?[^\s"",;&]+", ignoreCase: true)),
        ("email", Create(@"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
        ("ssn", Create(@"\b\d{3}-\d{2}-\d{4}\b")),
    ];

    private static readonly Regex CardCandidate = Create(@"\b(?:\d[ -]?){13,19}\b");

    private static Regex Create(string pattern, bool ignoreCase = false) =>
        new(pattern, RegexOptions.CultureInvariant | RegexOptions.NonBacktracking | (ignoreCase ? RegexOptions.IgnoreCase : RegexOptions.None), TimeSpan.FromSeconds(1));

    /// <summary>Redacts a key or value. Null becomes empty text. Binary content is described, never shown.</summary>
    public RedactedText Redact(byte[]? bytes, int? maxBytes = null)
    {
        if (bytes is null)
        {
            return new("", 0, false, 0);
        }

        var limit = maxBytes ?? options.MaxValueBytes;
        var truncated = bytes.Length > limit;
        string text;
        try
        {
            // Cut on a character boundary so truncation cannot produce an invalid sequence.
            var slice = bytes.AsSpan(0, Math.Min(bytes.Length, limit));
            text = new UTF8Encoding(false, true).GetString(truncated ? TrimIncompleteTail(slice) : slice);
        }
        catch (DecoderFallbackException)
        {
            return new($"[binary data, {bytes.Length} bytes]", 0, false, bytes.Length);
        }

        var count = 0;
        if (!truncated && LooksLikeJson(text) && TryRedactJson(text, ref count) is { } json)
        {
            text = json;
        }

        text = RedactPatterns(text, ref count);
        return new(text, count, truncated, bytes.Length);
    }

    /// <summary>Redacts a header value; headers named like credentials are masked whole.</summary>
    public RedactedText RedactHeader(string name, byte[]? value) =>
        SensitiveFields.Any(f => name.Contains(f, StringComparison.OrdinalIgnoreCase))
            ? new(Mask, 1, false, value?.Length ?? 0)
            : Redact(value, 256);

    private static ReadOnlySpan<byte> TrimIncompleteTail(ReadOnlySpan<byte> bytes)
    {
        var end = bytes.Length;
        // Step back over continuation bytes, and the lead byte they belong to, when the cut fell inside a character.
        var i = end - 1;
        var continuation = 0;
        while (i >= 0 && (bytes[i] & 0b1100_0000) == 0b1000_0000 && continuation < 3)
        {
            i--;
            continuation++;
        }

        if (i >= 0 && bytes[i] >= 0b1100_0000)
        {
            var needed = bytes[i] >= 0b1111_0000 ? 3 : bytes[i] >= 0b1110_0000 ? 2 : 1;
            if (continuation < needed)
            {
                return bytes[..i];
            }
        }

        return bytes;
    }

    private static bool LooksLikeJson(string text)
    {
        var trimmed = text.AsSpan().TrimStart();
        return trimmed.Length > 0 && trimmed[0] is '{' or '[';
    }

    private static string? TryRedactJson(string text, ref int count)
    {
        try
        {
            var node = JsonNode.Parse(text);
            var local = 0;
            node = RedactNode(node, ref local);
            count += local;
            return node?.ToJsonString(new JsonSerializerOptions { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static JsonNode? RedactNode(JsonNode? node, ref int count)
    {
        switch (node)
        {
            case JsonObject obj:
                foreach (var key in obj.Select(p => p.Key).ToList())
                {
                    if (SensitiveFields.Any(f => key.Contains(f, StringComparison.OrdinalIgnoreCase)) && obj[key] is not JsonObject and not JsonArray)
                    {
                        obj[key] = Mask;
                        count++;
                    }
                    else
                    {
                        RedactNode(obj[key], ref count); // containers are edited in place; re-assigning a node to its own parent throws
                    }
                }

                return obj;
            case JsonArray array:
                foreach (var item in array)
                {
                    RedactNode(item, ref count);
                }

                return array;
            default:
                return node;
        }
    }

    private static string RedactPatterns(string text, ref int count)
    {
        var total = count;
        foreach (var (name, pattern) in Patterns)
        {
            text = pattern.Replace(text, _ =>
            {
                total++;
                return $"[REDACTED:{name}]";
            });
        }

        text = CardCandidate.Replace(text, m =>
        {
            if (!PassesLuhn(m.Value))
            {
                return m.Value;
            }

            total++;
            return "[REDACTED:card]";
        });
        count = total;
        return text;
    }

    private static bool PassesLuhn(string candidate)
    {
        var digits = candidate.Where(char.IsAsciiDigit).Select(c => c - '0').ToArray();
        if (digits.Length is < 13 or > 19)
        {
            return false;
        }

        var sum = 0;
        for (var i = 0; i < digits.Length; i++)
        {
            var d = digits[digits.Length - 1 - i];
            if (i % 2 == 1)
            {
                d *= 2;
                if (d > 9)
                {
                    d -= 9;
                }
            }

            sum += d;
        }

        return sum % 10 == 0;
    }
}
