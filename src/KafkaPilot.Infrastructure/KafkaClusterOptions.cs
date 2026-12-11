namespace KafkaPilot.Infrastructure;

/// <summary>How to reach one cluster.</summary>
public sealed class KafkaClusterOptions
{
    /// <summary>Name under which this cluster's history is stored.</summary>
    public string Name { get; set; } = "local";

    /// <summary>Comma-separated host:port list.</summary>
    public string BootstrapServers { get; set; } = "localhost:9092,localhost:9093,localhost:9094";

    /// <summary>Upper bound for each broker request.</summary>
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Extra librdkafka properties such as security.protocol, sasl.* and ssl.*.
    /// Supply secrets through environment variables, never source control.
    /// </summary>
    public Dictionary<string, string> Properties { get; set; } = [];
}
