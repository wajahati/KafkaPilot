using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;

namespace KafkaPilot.Infrastructure;

/// <summary>Claim types set on an authenticated API key.</summary>
public static class ApiKeyClaims
{
    /// <summary>The tool categories the key is limited to, comma-separated.</summary>
    public const string Categories = "kafkapilot:categories";
}

/// <summary>One API key's stored form. The key itself is never stored; only its hash.</summary>
public sealed class KeyOptions
{
    /// <summary>SHA-256 of the key as 64 hex characters (see --generate-key).</summary>
    public string Hash { get; set; } = "";

    /// <summary>Optional comma-separated categories this key may use; it can only narrow the global policy.</summary>
    public string? Categories { get; set; }
}

/// <summary>Checks bearer API keys against their stored hashes.</summary>
public sealed class ApiKeyAuthenticator(IReadOnlyDictionary<string, KeyOptions> keys)
{
    private readonly List<(string Name, byte[] Hash, string? Categories)> _keys =
        [.. keys.Select(k => (k.Key, Convert.FromHexString(k.Value.Hash), k.Value.Categories))];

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
            claims.Add(new(ApiKeyClaims.Categories, matchedCategories));
        }

        return new(new ClaimsIdentity(claims, "ApiKey", ClaimTypes.Name, ClaimTypes.Role));
    }
}
