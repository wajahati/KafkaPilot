namespace KafkaPilot.Tests.Integration;

internal static class Eventually
{
    /// <summary>
    /// Reads until <paramref name="done"/> accepts the value, for about ten seconds. A broker applies a committed change
    /// a moment after the controller acknowledges it, so a read straight after a write can still see the old value.
    /// Returns the last value read, so the assertion that follows shows what the broker said.
    /// </summary>
    public static async Task<T> Read<T>(Func<Task<T>> read, Func<T, bool> done, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            var value = await read();
            if (done(value) || attempt >= 20)
            {
                return value;
            }

            await Task.Delay(500, cancellationToken);
        }
    }
}
