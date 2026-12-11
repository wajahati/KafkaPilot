using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;

namespace KafkaPilot.McpServer;

/// <summary>One API key's stored form. The key itself is never stored; only its hash.</summary>
public sealed class KeyOptions
{
    /// <summary>SHA-256 of the key as 64 hex characters (see --generate-key).</summary>
    public string Hash { get; set; } = "";

    /// <summary>Optional comma-separated categories this key may use; it can only narrow the global policy.</summary>
    public string? Categories { get; set; }
}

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

/// <summary>Checks bearer API keys against their stored hashes.</summary>
public sealed class ApiKeyAuthenticator(HttpOptions options)
{
    private readonly List<(string Name, byte[] Hash, string? Categories)> _keys =
        [.. options.Keys.Select(k => (k.Key, Convert.FromHexString(k.Value.Hash), k.Value.Categories))];

    /// <summary>Generates a new key and the hash to store for it.</summary>
    public static (string Key, string Hash) Generate()
    {
        var key = "kp_" + Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)).Replace('+', '-').Replace('/', '_').TrimEnd('=');
        return (key, HashOf(key));
    }

    /// <summary>The stored form of a key. Keys are 256 random bits, so an unsalted hash is sufficient.</summary>
    public static string HashOf(string key) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key)));

    /// <summary>The caller an Authorization header identifies, or null. Comparison is constant-time and checks every key.</summary>
    public ClaimsPrincipal? Authenticate(string? authorizationHeader)
    {
        const string prefix = "Bearer ";
        if (authorizationHeader is null || !authorizationHeader.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var presented = SHA256.HashData(Encoding.UTF8.GetBytes(authorizationHeader[prefix.Length..].Trim()));
        string? matchedName = null;
        string? matchedCategories = null;
        foreach (var (name, hash, categories) in _keys)
        {
            if (CryptographicOperations.FixedTimeEquals(presented, hash))
            {
                matchedName = name;
                matchedCategories = categories;
            }
        }

        if (matchedName is null)
        {
            return null;
        }

        List<Claim> claims = [new(ClaimTypes.Name, matchedName)];
        if (matchedCategories is not null)
        {
            claims.Add(new(Caller.CategoriesClaim, matchedCategories));
        }

        return new(new ClaimsIdentity(claims, "ApiKey", ClaimTypes.Name, ClaimTypes.Role));
    }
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
