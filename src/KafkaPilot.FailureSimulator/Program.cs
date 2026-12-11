using System.Diagnostics;

// Injects faults into the local Docker lab only: it talks to localhost and the lab's compose project.
const string Producer = "http://localhost:8091/settings";
const string Consumer = "http://localhost:8092/settings";

var scenarios = new SortedDictionary<string, (string Description, Func<Task> Run)>(StringComparer.Ordinal)
{
    ["slow-consumer"] = ("order consumer takes 250 ms per message", () => Set(Consumer, "processingMs=250")),
    ["consumer-crash"] = ("kill the order consumer", () => Docker("kill", "order-consumer")),
    ["restart-storm"] = ("restart the order consumer five times", async () =>
    {
        for (var i = 0; i < 5; i++)
        {
            await Docker("restart", "order-consumer");
            await Task.Delay(TimeSpan.FromSeconds(5));
        }
    }),
    ["hot-partition"] = ("80% of orders share one key", () => Set(Producer, "hotKeyShare=0.8")),
    ["database-slowdown"] = ("each order waits 300 ms in PostgreSQL", () => Set(Consumer, "databaseDelayMs=300")),
    ["processing-errors"] = ("30% of processing attempts throw", () => Set(Consumer, "failureRate=0.3")),
    ["broker-down"] = ("stop broker 3", () => Docker("stop", "kafka-3")),
    ["retention-expiry"] = ("stop the order consumer and expire unread orders", async () =>
    {
        await Docker("stop", "order-consumer");
        await Configs("--alter", "--add-config", "retention.ms=30000,segment.ms=10000");
    }),
    ["traffic-surge"] = ("produce 200 orders per second", () => Set(Producer, "ratePerSecond=200")),
    ["recover"] = ("undo every scenario", async () =>
    {
        await Docker("start", "kafka-3", "order-consumer");
        await Configs("--alter", "--delete-config", "retention.ms,segment.ms");
        await Task.Delay(TimeSpan.FromSeconds(3));
        await Set(Producer, "ratePerSecond=20&hotKeyShare=0");
        await Set(Consumer, "processingMs=10&failureRate=0&databaseDelayMs=0");
    }),
};

if (args.Length != 1 || !scenarios.TryGetValue(args[0], out var scenario))
{
    Console.Error.WriteLine("Usage: simulate <scenario>");
    foreach (var (name, s) in scenarios)
    {
        Console.Error.WriteLine($"  {name,-18} {s.Description}");
    }

    return 1;
}

await scenario.Run();
Console.WriteLine($"{args[0]}: {scenario.Description}");
return 0;

static async Task Set(string endpoint, string query)
{
    using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
    (await http.PostAsync($"{endpoint}?{query}", null)).EnsureSuccessStatusCode();
}

// Topic "orders" only. Deleting a config that is not set is reported by Kafka and is harmless.
static Task Configs(params string[] change) => Compose(
    ["exec", "-T", "kafka-1", "/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "kafka-1:29092",
        "--entity-type", "topics", "--entity-name", "orders", .. change],
    tolerateFailure: change.Contains("--delete-config"));

static Task Docker(params string[] arguments) => Compose(arguments);

static async Task Compose(string[] arguments, bool tolerateFailure = false)
{
    var root = new DirectoryInfo(Directory.GetCurrentDirectory());
    while (root is not null && !File.Exists(Path.Combine(root.FullName, "docker-compose.yml")))
    {
        root = root.Parent;
    }

    var start = new ProcessStartInfo("docker") { WorkingDirectory = root?.FullName ?? throw new InvalidOperationException("Run from inside the repository.") };
    foreach (var argument in (string[])["compose", .. arguments])
    {
        start.ArgumentList.Add(argument);
    }

    using var process = Process.Start(start)!;
    await process.WaitForExitAsync();
    if (process.ExitCode != 0 && !tolerateFailure)
    {
        throw new InvalidOperationException($"docker compose {string.Join(' ', arguments)} exited with {process.ExitCode}.");
    }
}
