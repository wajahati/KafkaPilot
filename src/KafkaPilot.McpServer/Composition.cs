using System.Text.Json;
using System.Text.Json.Serialization;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Server;
using Serilog;
using Serilog.Events;

namespace KafkaPilot.McpServer;

/// <summary>Everything the server needs apart from how clients reach it, shared by the stdio and HTTP hosts.</summary>
public static class Composition
{
    /// <summary>Registers logging, Kafka access, diagnostics, tools, resources and prompts. <paramref name="transport"/> adds the transport.</summary>
    public static void AddKafkaPilot(this IHostApplicationBuilder builder, Action<IMcpServerBuilder> transport)
    {
        // stdout carries the MCP protocol on stdio, so every log line goes to stderr.
        builder.Logging.ClearProviders();
        builder.Services.AddSerilog(log => log
            .MinimumLevel.Information()
            .MinimumLevel.Override("Microsoft", LogEventLevel.Warning)
            .MinimumLevel.Override("ModelContextProtocol", LogEventLevel.Warning)
            .WriteTo.Console(standardErrorFromLevel: LogEventLevel.Verbose, formatProvider: System.Globalization.CultureInfo.InvariantCulture));

    builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Kafka").Get<KafkaClusterOptions>() ?? new KafkaClusterOptions());
    builder.Services.AddSingleton<IKafkaReader, KafkaReader>();
    builder.Services.AddSingleton(TimeProvider.System);
    builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:History").Get<HistoryOptions>() ?? new HistoryOptions());
    builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Trend").Get<TrendOptions>() ?? new TrendOptions());

    // History is optional: without a database the live tools still work.
    if (builder.Configuration["KafkaPilot:Database:ConnectionString"] is { Length: > 0 } database)
    {
        builder.Services.AddDbContextFactory<HistoryDbContext>(o => o.UseNpgsql(database));
        builder.Services.AddSingleton<ILagHistoryStore, LagHistoryStore>();
        builder.Services.AddSingleton<DiagnosticStore>();
        builder.Services.AddSingleton<AuditStore>();
        builder.Services.AddSingleton<ApprovalStore>();
    }
    if (builder.Configuration["KafkaPilot:Prometheus:Url"] is { Length: > 0 } prometheus)
    {
        var source = new PrometheusMetricsSource(
            new HttpClient { BaseAddress = new Uri(prometheus.TrimEnd('/') + "/"), Timeout = TimeSpan.FromSeconds(10) });
        builder.Services.AddSingleton<IConsumerMetricsSource>(source);
        builder.Services.AddSingleton<IBrokerMetricsSource>(source);
    }

    builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Diagnostics").Get<DiagnosticOptions>() ?? new DiagnosticOptions());
    builder.Services.AddSingleton(services => DiagnosticEngine.Default(services.GetRequiredService<DiagnosticOptions>()));
    builder.Services.AddSingleton(services => new EvidenceCollector(
        services.GetRequiredService<IKafkaReader>(), services.GetRequiredService<TimeProvider>(), services.GetRequiredService<TrendOptions>(),
        services.GetRequiredService<DiagnosticOptions>(), services.GetRequiredService<KafkaClusterOptions>().Name,
        services.GetService<ILagHistoryStore>(), services.GetService<IConsumerMetricsSource>(), services.GetService<IBrokerMetricsSource>()));
    var messageOptions = builder.Configuration.GetSection("KafkaPilot:Messages").Get<MessageOptions>() ?? new MessageOptions();
    builder.Services.AddSingleton(messageOptions);
    builder.Services.AddSingleton(new TopicAllowList(messageOptions.AllowedTopics));
    builder.Services.AddSingleton<MessageRedactor>();
    builder.Services.AddSingleton<IMessageReader, MessageReader>();
    var writeOptions = builder.Configuration.GetSection("KafkaPilot:Writes").Get<WriteOptions>() ?? new WriteOptions();
    builder.Services.AddSingleton(writeOptions);
    // Writes use their own connection when one is configured (so a read-only principal can serve everything else).
    builder.Services.AddSingleton<IKafkaWriter>(services => new KafkaWriter(
        builder.Configuration.GetSection("KafkaPilot:KafkaWrite").Get<KafkaClusterOptions>() ?? services.GetRequiredService<KafkaClusterOptions>(),
        services.GetRequiredService<ILogger<KafkaWriter>>()));
    builder.Services.AddSingleton<ApprovalGate>();
    builder.Services.AddSingleton(new RateLimitOptions(builder.Configuration.GetValue("KafkaPilot:RateLimit:CallsPerMinute", 120)));
    builder.Services.AddSingleton(new ToolPolicy(builder.Configuration.GetSection("KafkaPilot:Authorization").Get<AuthorizationOptions>() ?? new AuthorizationOptions()));
    builder.Services.AddSingleton<ToolCallGuard>();

    var json = new JsonSerializerOptions(McpJsonUtilities.DefaultOptions) { Converters = { new JsonStringEnumConverter() } };

    var mcp = builder.Services.AddMcpServer();
    transport(mcp);
    mcp.WithTools<KafkaTools>(json)
        .WithTools<HistoryTools>(json)
        .WithTools<PerformanceTools>(json)
        .WithTools<DiagnosticsTools>(json)
        .WithTools<InspectionTools>(json)
        .WithTools<MessageTools>(json)
        .WithTools<WriteTools>(json)
        .WithResources<KafkaPilotResources>()
        .WithPrompts<KafkaPilotPrompts>();

    // The guard needs services, so it is attached once they exist.
    builder.Services.AddOptions<ModelContextProtocol.Server.McpServerOptions>()
        .Configure<ToolCallGuard, ToolPolicy>((options, guard, policy) =>
        {
            options.Filters.Request.CallToolFilters.Add(guard.Wrap);
            options.Filters.Request.ListToolsFilters.Add(policy.FilterListing);
        });
    }
}
