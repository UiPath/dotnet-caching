using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Retires each stream of an instance group on its drained side, before the close; the step waits while one is not marked.</summary>
internal sealed class InstanceStreamDrain(StreamDrainGate gate, Func<string, IReadOnlyList<string>> streamsOf)
{
    internal const string Unavailable = "unavailable";

    /// <summary>Null once every stream of the group is marked for this move; else the first stream left and why.</summary>
    public async Task<string?> LeftAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        foreach (var stream in streamsOf(group))
        {
            if (StreamDrainGate.IsDrained(state, stream))
            {
                continue;
            }

            if (await RetireAsync(group, state, stream, cancellationToken).ConfigureAwait(false) is { } left)
            {
                return $"{stream}={left}";
            }
        }

        return null;
    }

    private async Task<string?> RetireAsync(string group, StateRecord state, string stream, CancellationToken cancellationToken)
    {
        try
        {
            var outcome = await gate.RetireAsync(group, state, stream, cancellationToken).ConfigureAwait(false);
            return outcome == StreamRetireOutcome.Retired ? null : outcome.ToString();
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unavailable;
        }
    }
}
