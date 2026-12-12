using System.Globalization;
using System.Text;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

// Not in the generic type: each constructed type would parse its own copy (S2743).
file static class ClearFormats
{
    internal static readonly CompositeFormat ScanFailed = CompositeFormat.Parse("The Clear of cache '{0}' is unavailable: a key scan or delete failed on an instance.");
}

internal sealed partial class InstanceMoveClient<T>
{
    private const string NoKeyScan = "The Clear of cache '{0}' needs the key scan of its instance move, which the runtime does not offer.";
    private const string NoState = "The Clear of cache '{0}' is unavailable: the node knows no state of its instance move group.";
    private const string DeletesClosed = "The Clear of cache '{0}' is unavailable in this state of its move: the deletes of a cache with no origin are closed.";
    private const string DeleteFailed = "The Clear of cache '{0}' is unavailable while its group moves: a key delete was {1}.";
    private const string Refused = "refused";
    private const string NotProven = "not proven";
    private const int ClearBatch = 64;
    private const string MoveChanged = "The Clear of cache '{0}' is unavailable: its group's move changed during the Clear.";
    /// <summary>A unit of the epoch gate the caller holds for the whole Clear, so this node acknowledges no newer state and a move step that needs it waits; null when no state is known.</summary>
    internal InstanceAdmission? AdmitClear() => _runtime.Admit(_group);

    /// <summary>The state a Clear through the move runs under, checked before any event goes out.</summary>
    /// <exception cref="CacheUnavailableException">The runtime has no key scan, no state is known, or the state closes the cache's deletes.</exception>
    internal StateRecord StartClear(InstanceAdmission? held)
    {
        if (_runtime is not IInstanceKeyScan)
        {
            throw Unavailable(NoKeyScan);
        }

        var started = held?.State ?? throw Unavailable(NoState);
        if (InstanceWritePrograms.Of(started, _cache.NoOrigin, delete: true) == InstanceWriteProgram.Closed)
        {
            throw Unavailable(DeletesClosed);
        }

        return started;
    }

    /// <summary>Deletes every key of the cache on the instances that can hold it, each through the delete program of the state adopted for it.</summary>
    /// <exception cref="CacheUnavailableException">A delete was refused or not proven, the scan was void or failed, or the move changed its identity or direction.</exception>
    internal async Task ClearAsync(StateRecord started, CancellationToken cancellationToken)
    {
        try
        {
            foreach (var side in ClearOrder(started))
            {
                RequireSameMove(started);
                await ClearSideAsync(side, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            throw new CacheUnavailableException(string.Format(CultureInfo.InvariantCulture, ClearFormats.ScanFailed, _cache.Cache), ex);
        }

        RequireSameMove(started);
    }

    // The side the data leaves goes first, so a key promoted during the pass is found where it arrives; a source retired by the sweep is not scanned.
    private static RecordSide[] ClearOrder(StateRecord state)
    {
        if (state.Direction == MoverPasses.Reverse)
        {
            return [RecordSide.Dst, RecordSide.Src];
        }

        return state.State == KeyMoveStates.Done && state.Swept == state.Id ? [RecordSide.Dst] : Sides;
    }

    // The deletes of a batch run together, so their replica waits overlap and a batch costs about one wait per program step.
    private async Task ClearSideAsync(RecordSide side, CancellationToken cancellationToken)
    {
        var batch = new List<string>(ClearBatch);
        await foreach (var logical in ((IInstanceKeyScan)_runtime).KeysAsync(_group, _cache.Cache, side, cancellationToken).ConfigureAwait(false))
        {
            batch.Add(logical);
            if (batch.Count == ClearBatch)
            {
                await DeleteBatchAsync(batch, cancellationToken).ConfigureAwait(false);
                batch.Clear();
            }
        }

        await DeleteBatchAsync(batch, cancellationToken).ConfigureAwait(false);
    }

    private async Task DeleteBatchAsync(List<string> batch, CancellationToken cancellationToken)
    {
        var outcomes = await Task.WhenAll(batch.Select(logical => DeleteForClearAsync(logical, cancellationToken))).ConfigureAwait(false);
        foreach (var outcome in outcomes)
        {
            if (outcome != InstanceWriteOutcome.Applied)
            {
                // A step that saw the cancellation reports its delete unknown; the Clear ends cancelled, not unavailable.
                cancellationToken.ThrowIfCancellationRequested();
                throw Unavailable(DeleteFailed, outcome == InstanceWriteOutcome.Closed ? Refused : NotProven);
            }
        }
    }

    private async Task<InstanceWriteOutcome> DeleteForClearAsync(string logical, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null)
        {
            return InstanceWriteOutcome.Unknown;
        }

        InstanceWriteResult result;
        try
        {
            result = await _runtime.Writer.WriteAsync(_group, logical, _cache, admission.State, RedisValue.Null, MoveScripts.NoExpiry, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            result = default;
        }
        catch (OperationCanceledException)
        {
            SettleUnknown(admission);
            throw;
        }

        if (result.Outcome == InstanceWriteOutcome.Unknown)
        {
            SettleUnknown(admission);
        }

        return result.Outcome;
    }

    // A delete that may still land keeps its unit until it settles, so a move that starts meanwhile waits for it.
    private void SettleUnknown(InstanceAdmission admission)
    {
        if (admission.Detach() is { } unit)
        {
            PendingMutations.ReleaseAdmissionAsync(unit, _clock, _clock.After(_settleWithin())).Forget();
        }
    }

    // A reverse that starts during a forward Clear moves keys from the side not yet scanned to the side already scanned.
    private void RequireSameMove(StateRecord started)
    {
        if (_runtime.State(_group) is not { } now || now.MoveId != started.MoveId || now.Direction != started.Direction)
        {
            throw Unavailable(MoveChanged);
        }
    }

    private CacheUnavailableException Unavailable(string format, string? detail = null) => new(string.Format(CultureInfo.InvariantCulture, format, _cache.Cache, detail));
}
