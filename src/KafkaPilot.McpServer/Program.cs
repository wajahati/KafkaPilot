using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// dotnet KafkaPilot.McpServer.dll --generate-key <name>: print a new API key and the configuration that stores its hash.
if (args.Contains("--generate-key"))
{
    var name = args.SkipWhile(a => a != "--generate-key").Skip(1).FirstOrDefault(a => !a.StartsWith("--")) ?? "default";
    var (key, hash) = ApiKeyAuthenticator.Generate();
    Console.WriteLine($"API key (give it to the client, it is not stored anywhere): {key}");
    Console.WriteLine($"Configuration (stores only the hash):  KafkaPilot__Http__Keys__{name}__Hash={hash}");
    Console.WriteLine($"Optional, to limit this key's tools:    KafkaPilot__Http__Keys__{name}__Categories=Read,Diagnostics");
    return 0;
}

if (HttpHost.IsRequested(args))
{
    return await HttpHost.RunAsync(args);
}

var builder = Host.CreateApplicationBuilder(args);
builder.AddKafkaPilot(mcp => mcp.WithStdioServerTransport());
await builder.Build().RunAsync();
return 0;
