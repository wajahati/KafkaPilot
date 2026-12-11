using System.Security.Claims;

namespace KafkaPilot.McpServer;

/// <summary>Who is calling, and which tool categories that caller may use (null means no extra restriction).</summary>
public sealed record Caller(string Name, IReadOnlySet<ToolCategory>? Categories)
{
    /// <summary>Claim carrying the caller's categories, comma-separated.</summary>
    public const string CategoriesClaim = KafkaPilot.Infrastructure.ApiKeyClaims.Categories;

    /// <summary>A local stdio client: trusted by the process that started it, limited only by the global policy.</summary>
    public static Caller Stdio { get; } = new("stdio", null);

    /// <summary>The authenticated HTTP caller, or <see cref="Stdio"/> when there is no authenticated user.</summary>
    public static Caller From(ClaimsPrincipal? user)
    {
        if (user?.Identity is not { IsAuthenticated: true })
        {
            return Stdio;
        }

        var categories = user.FindFirst(CategoriesClaim)?.Value;
        return new(
            user.Identity.Name ?? "unknown",
            categories is null ? null : categories.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(Enum.Parse<ToolCategory>).ToHashSet());
    }
}
