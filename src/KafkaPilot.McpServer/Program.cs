using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.RateLimiting;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using Serilog;
using Serilog.Events;

var builder = Host.CreateApplicationBuilder(args);

// stdout carries the MCP protocol, so every log line goes to stderr.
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
}
if (builder.Configuration["KafkaPilot:Prometheus:Url"] is { Length: > 0 } prometheus)
{
    builder.Services.AddSingleton<IConsumerMetricsSource>(new PrometheusMetricsSource(
        new HttpClient { BaseAddress = new Uri(prometheus.TrimEnd('/') + "/"), Timeout = TimeSpan.FromSeconds(10) }));
}

builder.Services.AddSingleton(builder.Configuration.GetSection("KafkaPilot:Diagnostics").Get<DiagnosticOptions>() ?? new DiagnosticOptions());
builder.Services.AddSingleton(services => DiagnosticEngine.Default(services.GetRequiredService<DiagnosticOptions>()));
builder.Services.AddSingleton(services => new EvidenceCollector(
    services.GetRequiredService<IKafkaReader>(), services.GetRequiredService<TimeProvider>(), services.GetRequiredService<TrendOptions>(),
    services.GetRequiredService<DiagnosticOptions>(), services.GetRequiredService<KafkaClusterOptions>().Name,
    services.GetService<ILagHistoryStore>(), services.GetService<IConsumerMetricsSource>()));
var messageOptions = builder.Configuration.GetSection("KafkaPilot:Messages").Get<MessageOptions>() ?? new MessageOptions();
builder.Services.AddSingleton(messageOptions);
builder.Services.AddSingleton(new TopicAllowList(messageOptions.AllowedTopics));
builder.Services.AddSingleton<MessageRedactor>();
builder.Services.AddSingleton<IMessageReader, MessageReader>();
builder.Services.AddSingleton<RateLimiter>(new TokenBucketRateLimiter(new TokenBucketRateLimiterOptions
{
    TokenLimit = builder.Configuration.GetValue("KafkaPilot:RateLimit:CallsPerMinute", 120),
    TokensPerPeriod = builder.Configuration.GetValue("KafkaPilot:RateLimit:CallsPerMinute", 120),
    ReplenishmentPeriod = TimeSpan.FromMinutes(1),
}));
builder.Services.AddSingleton(new ToolPolicy(builder.Configuration.GetSection("KafkaPilot:Authorization").Get<AuthorizationOptions>() ?? new AuthorizationOptions()));
builder.Services.AddSingleton<ToolCallGuard>();

var json = new JsonSerializerOptions(McpJsonUtilities.DefaultOptions) { Converters = { new JsonStringEnumConverter() } };

builder.Services.AddMcpServer()
    .WithStdioServerTransport()
    .WithTools<KafkaTools>(json)
    .WithTools<HistoryTools>(json)
    .WithTools<PerformanceTools>(json)
    .WithTools<DiagnosticsTools>(json)
    .WithTools<InspectionTools>(json)
    .WithTools<MessageTools>(json)
    .WithResources<KafkaPilotResources>()
    .WithPrompts<KafkaPilotPrompts>();

// The guard needs services, so it is attached once they exist.
builder.Services.AddOptions<ModelContextProtocol.Server.McpServerOptions>()
    .Configure<ToolCallGuard, ToolPolicy>((options, guard, policy) =>
    {
        options.Filters.Request.CallToolFilters.Add(guard.Wrap);
        options.Filters.Request.ListToolsFilters.Add(policy.FilterListing);
    });

await builder.Build().RunAsync();
