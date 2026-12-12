namespace KafkaPilot.Core;

/// <summary>A named cluster resource (topic, group, broker) does not exist.</summary>
public sealed class ResourceNotFoundException(string kind, string name)
    : Exception($"{kind} '{name}' was not found on the cluster, or the Kafka user is not allowed to see it (Kafka reports both the same way).");
