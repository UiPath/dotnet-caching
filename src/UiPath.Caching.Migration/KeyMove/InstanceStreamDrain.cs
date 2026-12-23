namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Retires each stream of an instance group on its drained side, before the close; the step waits while one is not marked.</summary>
internal sealed class InstanceStreamDrain(StreamDrainGate gate, Func<string, IReadOnlyList<string>> streamsOf)
{
    internal const string Unavailable = "unavailable";

    /// <summary>Null once every stream of the group is marked for this move, and on the way back also gone again; else the first stream left and why.</summary>
    public async Task<string?> LeftAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        foreach (var stream in streamsOf(group))
        {
            // On the way back a marked stream is retired again, which answers at once for one that is gone: a node that had not read the stamp yet, or
            // one of an earlier build, may have written it again, and the step waits until that stream is drained too.
            if (StreamDrainGate.IsDrained(state, stream) && state.Direction != MoverPasses.Reverse)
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
