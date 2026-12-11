using System.Text.Json;

namespace KafkaPilot.McpServer;

/// <summary>Turns tool arguments into something safe to log and audit: values that may carry content are replaced by their length.</summary>
public static class ArgumentSanitizer
{
    private static readonly HashSet<string> Sensitive = new(StringComparer.OrdinalIgnoreCase)
    {
        "query", "value", "key", "payload", "text", "content", "message", "password", "secret", "token", "authorization", "credentials",
    };

    private const int MaxLength = 200;

    /// <summary>Arguments by name, with sensitive ones masked and long ones cut.</summary>
    public static Dictionary<string, string> Sanitize(IDictionary<string, JsonElement>? arguments) =>
        arguments is null
            ? []
            : arguments.ToDictionary(a => a.Key, a =>
            {
                var text = a.Value.ToString();
                if (Sensitive.Contains(a.Key))
                {
                    return $"[withheld, {text.Length} characters]";
                }

                return text.Length <= MaxLength ? text : text[..MaxLength] + "...";
            });
}
