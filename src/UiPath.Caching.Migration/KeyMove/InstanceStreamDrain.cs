namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Retires each stream of an instance group on its drained side, before the close; the step waits while one is not marked.</summary>
internal sealed class InstanceStreamDrain(StreamDrainGate gate, Func<string, IReadOnlyList<string>> streamsOf)
{
    internal const string Unavailable = "unavailable";

    /// <summary>The check of the group's streams for a step of <paramref name="state"/>; null for a group with no stream, such as one on Pub/Sub or with broadcast off.</summary>
    public Func<Task<string?>>? For(string group, StateRecord state, CancellationToken cancellationToken, Func<Task<DrainNodeList?>>? nodes = null) =>
        streamsOf(group).Count == 0 ? null : () => LeftAsync(group, state, cancellationToken, nodes);

    public Task<DrainNodeList?> ReadNodeListAsync(CancellationToken cancellationToken) => gate.ReadNodeListAsync(cancellationToken);

    /// <summary>Looks at every stream of the group not retired yet, so their waits run at the same time and also while a gate holds the retire.</summary>
    public async Task LookAsync(string group, StateRecord state, Func<Task<DrainNodeList?>> nodes, CancellationToken cancellationToken)
    {
        foreach (var stream in streamsOf(group).Where(stream => !StreamDrainGate.IsDrained(state, stream)))
        {
            try
            {
                await gate.LookAsync(group, state, stream, nodes, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // The look ends here, so that a pass does not wait one timeout for each stream; the next pass looks at all of them again.
                return;
            }
        }
    }

    /// <summary>Whether the stream is one of the group's.</summary>
    public bool Drains(string group, string stream) => streamsOf(group).Contains(stream, StringComparer.Ordinal);

    public Task<ApproveResult> ApproveAbandonAsync(string group, StateRecord state, string stream, string consumerGroup, string confirm, string operatorId, CancellationToken cancellationToken) =>
        gate.ApproveAbandonAsync(group, state, stream, consumerGroup, confirm, operatorId, cancellationToken);

    public Task<ApproveResult> ApproveDiscardAsync(string group, StateRecord state, string stream, string confirm, string operatorId, CancellationToken cancellationToken) =>
        gate.ApproveDiscardAsync(group, state, stream, confirm, operatorId, cancellationToken);

    /// <summary>Null once every stream of the group is marked for this move, and on the way back holds no entry again; else the first stream left and why.</summary>
    public async Task<string?> LeftAsync(string group, StateRecord state, CancellationToken cancellationToken, Func<Task<DrainNodeList?>>? nodes = null)
    {
        foreach (var stream in streamsOf(group))
        {
            if (StreamDrainGate.IsDrained(state, stream) && await DoneAsync(state, stream).ConfigureAwait(false) is { } done)
            {
                if (done)
                {
                    continue;
                }

                return $"{stream}={Unavailable}";
            }

            if (await RetireAsync(group, state, stream, nodes, cancellationToken).ConfigureAwait(false) is { } left)
            {
                return $"{stream}={left}";
            }
        }

        return null;
    }

    // A marked stream stays done on the forward close. On the way back a node that had not read the stamp yet, or one of an earlier build, may have
    // written it again: one that holds entries, or pending deliveries of entries trimmed since, is retired again, while one with neither, as a subscriber
    // that makes its group again leaves it, stays, so it is not deleted on every pass. Null for a stream to retire again; false when it could not be read.
    private async Task<bool?> DoneAsync(StateRecord state, string stream)
    {
        if (state.Direction != MoverPasses.Reverse)
        {
            return true;
        }

        try
        {
            return await gate.HoldsWorkAsync(state, stream).ConfigureAwait(false) ? null : true;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    private async Task<string?> RetireAsync(string group, StateRecord state, string stream, Func<Task<DrainNodeList?>>? nodes, CancellationToken cancellationToken)
    {
        try
        {
            var outcome = await gate.RetireAsync(group, state, stream, cancellationToken, nodes).ConfigureAwait(false);
            return outcome == StreamRetireOutcome.Retired ? null : outcome.ToString();
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unavailable;
        }
    }
}
