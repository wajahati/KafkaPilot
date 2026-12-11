using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.HostFiltering;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaPilot.McpServer;

/// <summary>The Streamable HTTP host: authenticated, localhost by default, with Host and Origin checks.</summary>
public static class HttpHost
{
    /// <summary>True when the HTTP transport was asked for, by <c>--transport http</c> or KafkaPilot__Transport=Http.</summary>
    public static bool IsRequested(string[] args) =>
        string.Equals(Environment.GetEnvironmentVariable("KafkaPilot__Transport"), "Http", StringComparison.OrdinalIgnoreCase)
        || args.Zip(args.Skip(1)).Any(p => p.First == "--transport" && p.Second.Equals("http", StringComparison.OrdinalIgnoreCase))
        || args.Contains("--transport=http", StringComparer.OrdinalIgnoreCase);

    /// <summary>Runs the server until stopped. Returns a non-zero exit code when the configuration is unsafe.</summary>
    public static async Task<int> RunAsync(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var options = builder.Configuration.GetSection("KafkaPilot:Http").Get<HttpOptions>() ?? new HttpOptions();
        try
        {
            HttpSecurity.Validate(options);
            _ = new ToolPolicy(builder.Configuration.GetSection("KafkaPilot:Authorization").Get<AuthorizationOptions>() ?? new AuthorizationOptions());
        }
        catch (InvalidOperationException e)
        {
            await Console.Error.WriteLineAsync(e.Message);
            return 1;
        }

        builder.WebHost.UseUrls(options.Urls.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(new ApiKeyAuthenticator(options.Keys));
        builder.Services.Configure<HostFilteringOptions>(o => o.AllowedHosts = [.. Split(options.AllowedHosts)]);
        builder.AddKafkaPilot(mcp => mcp.WithHttpTransport(o => o.Stateless = true));

        var app = builder.Build();
        var origins = Split(options.AllowedOrigins).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var authenticator = app.Services.GetRequiredService<ApiKeyAuthenticator>();
        var logger = app.Services.GetRequiredService<ILoggerFactory>().CreateLogger("KafkaPilot.Http");

        app.UseHostFiltering();

        // Browsers send Origin; a page on another site must not be able to drive this server.
        app.Use(async (context, next) =>
        {
            if (context.Request.Headers.Origin is { Count: > 0 } origin && !origins.Contains(origin.ToString()))
            {
                logger.LogWarning("Refused a request with Origin {Origin}", origin.ToString());
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                await context.Response.WriteAsync("Origin not allowed.");
                return;
            }

            await next();
        });

        app.MapGet("/health", () => "ok");

        app.Use(async (context, next) =>
        {
            if (context.Request.Path.StartsWithSegments("/mcp"))
            {
                var user = authenticator.Authenticate(context.Request.Headers.Authorization);
                if (user is null)
                {
                    logger.LogWarning("Refused an unauthenticated request from {Remote}", context.Connection.RemoteIpAddress);
                    context.Response.StatusCode = StatusCodes.Status401Unauthorized;
                    context.Response.Headers.WWWAuthenticate = "Bearer realm=\"kafkapilot\"";
                    await context.Response.WriteAsync("Authentication required.");
                    return;
                }

                context.User = user;
            }

            await next();
        });

        app.MapMcp("/mcp");
        logger.LogInformation("KafkaPilot MCP over HTTP on {Urls} with {Keys} API key(s)", options.Urls, options.Keys.Count);
        await app.RunAsync();
        return 0;
    }

    private static IEnumerable<string> Split(string text) => text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
}
