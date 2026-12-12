using Confluent.Kafka;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// librdkafka says why it cannot use a broker (bad credentials, untrusted certificate, missing permission) only through its
/// error callback; the call that was waiting just times out. This remembers the latest such reason so the failure the
/// caller sees names it.
/// </summary>
internal sealed class ClientErrors(TimeSpan window)
{
    private const string Marker = "kafkapilot.explained";

    private sealed record Cause(string Reason, long At);

    private volatile Cause? _latest;

    /// <summary>Error callback for a client.</summary>
    public void Record(Error error)
    {
        // "All brokers are down" is the symptom of every connection failure, never the reason for one.
        if (error.Code != ErrorCode.Local_AllBrokersDown)
        {
            _latest = new(error.Reason, Environment.TickCount64);
        }
    }

    /// <summary>Runs <paramref name="call"/> and, when it fails for a client-side reason, adds the recorded cause to the error.</summary>
    public async Task<T> RunAsync<T>(Func<Task<T>> call)
    {
        try
        {
            return await call();
        }
        catch (Exception e) when (TryExplain(e, out var explained))
        {
            throw explained;
        }
    }

    /// <inheritdoc cref="RunAsync{T}(Func{Task{T}})"/>
    public async Task RunAsync(Func<Task> call)
    {
        try
        {
            await call();
        }
        catch (Exception e) when (TryExplain(e, out var explained))
        {
            throw explained;
        }
    }

    private bool TryExplain(Exception e, out Exception explained)
    {
        explained = e;
        if (e.Data.Contains(Marker))
        {
            return false;
        }

        // A stale reason from an earlier incident must not be blamed for an unrelated failure.
        if (_latest is not { } cause || Environment.TickCount64 - cause.At > window.TotalMilliseconds || e.Message.Contains(cause.Reason, StringComparison.Ordinal))
        {
            return false;
        }

        switch (e)
        {
            // Negative codes are the client's own ("Timed out", "Broker transport failure"); broker codes already say what is wrong.
            case KafkaException { Error.Code: < 0 } kafka:
                explained = new KafkaException(new Error(kafka.Error.Code, $"{kafka.Error.Reason} ({cause.Reason})"), e);
                break;
            case TimeoutException:
                explained = new TimeoutException($"{e.Message} ({cause.Reason})", e);
                break;
            default:
                return false;
        }

        explained.Data[Marker] = true;
        return true;
    }
}
