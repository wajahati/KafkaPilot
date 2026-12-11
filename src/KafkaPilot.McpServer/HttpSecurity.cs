using KafkaPilot.Infrastructure;

namespace KafkaPilot.McpServer;

/// <summary>Settings of the Streamable HTTP transport. Bound from KafkaPilot:Http.</summary>
public sealed class HttpOptions
{
    /// <summary>Address to listen on. Loopback by default.</summary>
    public string Urls { get; set; } = "http://127.0.0.1:8765";

    /// <summary>API keys by name.</summary>
    public Dictionary<string, KeyOptions> Keys { get; set; } = [];

    /// <summary>Comma-separated Host header values accepted (protects against DNS rebinding).</summary>
    public string AllowedHosts { get; set; } = "localhost,127.0.0.1,[::1]";

    /// <summary>Comma-separated browser origins accepted. Empty means any request that carries an Origin header is refused.</summary>
    public string AllowedOrigins { get; set; } = "";

    /// <summary>Allow plain HTTP on a non-loopback address, for use behind a TLS-terminating proxy.</summary>
    public bool AllowPlainHttpOnNonLoopback { get; set; }
}

/// <summary>Refuses to start an insecure HTTP configuration.</summary>
public static class HttpSecurity
{
    /// <summary>Throws when keys are missing or malformed, a key names an unknown category, or a non-loopback plain-HTTP bind is not explicitly allowed.</summary>
    public static void Validate(HttpOptions options)
    {
        if (options.Keys.Count == 0)
        {
            throw new InvalidOperationException("HTTP transport needs at least one API key. Create one with: dotnet KafkaPilot.McpServer.dll --generate-key <name>");
        }

        foreach (var (name, key) in options.Keys)
        {
            if (key.Hash.Length != 64 || !key.Hash.All(char.IsAsciiHexDigit))
            {
                throw new InvalidOperationException($"Key '{name}' must have a Hash of 64 hex characters (SHA-256). Create one with --generate-key.");
            }

            foreach (var category in (key.Categories ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                if (!Enum.TryParse<ToolCategory>(category, true, out _))
                {
                    throw new InvalidOperationException($"Key '{name}' names unknown category '{category}'. Valid: {string.Join(", ", Enum.GetNames<ToolCategory>())}.");
                }
            }
        }

        foreach (var url in options.Urls.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri))
            {
                throw new InvalidOperationException($"'{url}' is not a valid URL.");
            }

            if (uri.Scheme == Uri.UriSchemeHttp && !IsLoopback(uri.Host) && !options.AllowPlainHttpOnNonLoopback)
            {
                throw new InvalidOperationException(
                    $"Refusing to serve plain HTTP on {uri.Host}: credentials would cross the network unencrypted. Use https, listen on loopback, or set KafkaPilot:Http:AllowPlainHttpOnNonLoopback=true behind a TLS-terminating proxy.");
            }
        }
    }

    /// <summary>True for localhost and loopback addresses.</summary>
    public static bool IsLoopback(string host) =>
        host.Equals("localhost", StringComparison.OrdinalIgnoreCase) || (System.Net.IPAddress.TryParse(host.Trim('[', ']'), out var ip) && System.Net.IPAddress.IsLoopback(ip));
}
