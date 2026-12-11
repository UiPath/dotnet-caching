using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

// A whole write or delete runs the writer's program of the state. A merge or a field delete needs the whole hash where it lands, so in a two-copy state the
// source copy is promoted first, or proven absent. When neither holds, the write becomes a whole-key delete for a cache with an origin, which reloads,
// and is not sent for a cache without one. The fill, the refresh and the life read run on the side that holds the cache.
internal sealed partial class InstanceMoveHashClient<T>
{
    private const int PromotionAttempts = 3;

    private enum FieldStep
    {
        None,
        Promote,
        Probe,
        Delete,
    }

    private enum FieldReady
    {
        Ready,
        Delete,
        Refused,
    }

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        if (LifetimeOf(options.Deadline) is not { } life)
        {
            return RemoveAsync(key, cancellationToken);
        }

        var entries = _codec.EncodeFields(fields, options.Metadata, out var lease);
        if (entries.Count == 0)
        {
            lease.Dispose();
            return options.Mode == HashCacheSetOption.KeyReplace ? RemoveAsync(key, cancellationToken) : new ValueTask<WriteResult>(WriteOutcome.Committed);
        }

        var op = options.Mode == HashCacheSetOption.KeyReplace ? InstanceHashOp.Replace : InstanceHashOp.Merge;
        return LeasedAsync(lease, WriteAsync(key, new InstanceHashEffect(op, Pairs(entries)), life, cancellationToken));
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
        WriteAsync(key, null, MoveScripts.NoExpiry, cancellationToken);

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        return fields.Length == 0
            ? new ValueTask<WriteResult>(WriteOutcome.Committed)
            : WriteAsync(key, new InstanceHashEffect(InstanceHashOp.DeleteFields, [.. fields.Select(static field => (RedisValue)field)]), MoveScripts.NoExpiry, cancellationToken);
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) =>
        RefreshCoreAsync(key, expiry, [], [], cancellationToken);

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken)
    {
        if (metadata is null)
        {
            return _codec.CachesNulls
                ? RefreshCoreAsync(key, expiry, [], [new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)], cancellationToken)
                : RefreshCoreAsync(key, expiry, [KnownFieldNames.MetadataKey], [], cancellationToken);
        }

        var set = _codec.EncodeFields(new Dictionary<string, T?>(), metadata)
            .Where(static entry => entry.Key == KnownFieldNames.MetadataKey)
            .Select(static entry => new HashEntry(entry.Key, entry.Value))
            .ToArray();
        return RefreshCoreAsync(key, expiry, [], set, cancellationToken);
    }

    public async ValueTask<WriteResult> FillAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var entries = _codec.EncodeFields(fields, options.Metadata, out var lease);
        using (lease)
        {
            if (LifetimeOf(options.Deadline) is not { } life || entries.Count == 0)
            {
                return WriteOutcome.NotSent;
            }

            var effect = new InstanceHashEffect(InstanceHashOp.Replace, Pairs(entries));
            using var admission = _runtime.Admit(_group);
            if (admission is null)
            {
                return WriteOutcome.NotSent;
            }

            if (admission.State is { Direction: not MoverPasses.Reverse, State: KeyMoveStates.Preparing or KeyMoveStates.Switching })
            {
                var filled = await _runtime.Writer.FillHashAsync(_group, _standardKey(key), _cache, admission.State, effect, life, cancellationToken).ConfigureAwait(false);
                return Typed(key, filled, admission);
            }

            return await FillPlainAsync(key, effect, life, admission, stored, cancellationToken).ConfigureAwait(false);
        }
    }

    private static RedisValue[] Pairs(IReadOnlyList<KeyValuePair<string, byte[]>> entries)
    {
        var pairs = new RedisValue[entries.Count * 2];
        for (var i = 0; i < entries.Count; i++)
        {
            pairs[2 * i] = entries[i].Key;
            pairs[(2 * i) + 1] = entries[i].Value;
        }

        return pairs;
    }

    private static async ValueTask<WriteResult> LeasedAsync(WriteLease lease, ValueTask<WriteResult> write)
    {
        using (lease)
        {
            return await write.ConfigureAwait(false);
        }
    }

    private static bool BeforeSweep(InstanceAdmission admission) => admission.State is { State: KeyMoveStates.Done } state && state.Swept != state.Id;

    // What a field write needs first in the state: nothing, a promotion of the source copy, proof that no source copy is left, or a whole-key delete.
    // With an origin, copying runs beside preparing and copying-back beside returning. Both write the copy a promotion reads whole, which it cannot
    // see coming, so the write deletes the key there. Without one, the states beside them are closed. Returning lands on the copy a probe would read.
    private static FieldStep FieldStepOf(StateRecord state, bool noOrigin)
    {
        if (state.State == KeyMoveStates.Off)
        {
            return FieldStep.None;
        }

        var reverse = state.Direction == MoverPasses.Reverse;
        return state.State switch
        {
            KeyMoveStates.Copying when !noOrigin => FieldStep.Delete,
            KeyMoveStates.Preparing when reverse => FieldStep.Delete,
            KeyMoveStates.Copying => FieldStep.Promote,
            KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Done when !reverse => FieldStep.None,
            _ => FieldStep.Probe,
        };
    }

    // The effect, or a key delete when it is null, under the adopted state.
    private async ValueTask<WriteResult> WriteAsync(string key, InstanceHashEffect? effect, long life, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null)
        {
            return WriteOutcome.NotSent;
        }

        var logical = _standardKey(key);
        if (effect is { Whole: false })
        {
            switch (await FieldWriteReadyAsync(logical, admission.State, cancellationToken).ConfigureAwait(false))
            {
                case FieldReady.Refused:
                    return WriteOutcome.NotSent;
                case FieldReady.Delete:
                    // The same program and checks as a key delete, so both copies go and a read loads the hash again from the origin.
                    effect = null;
                    life = MoveScripts.NoExpiry;
                    break;
            }
        }

        var result = await _runtime.Writer.WriteHashAsync(_group, logical, _cache, admission.State, effect, life, cancellationToken).ConfigureAwait(false);
        return Typed(key, result, admission);
    }

    // Ready when the copy a field write lands on holds the whole hash, or no hash: no other copy, a promoted one, or a source copy proven absent.
    private async ValueTask<FieldReady> FieldWriteReadyAsync(string logical, StateRecord state, CancellationToken cancellationToken)
    {
        try
        {
            var step = FieldStepOf(state, _cache.NoOrigin);
            if (step == FieldStep.Delete)
            {
                return _cache.NoOrigin ? FieldReady.Refused : FieldReady.Delete;
            }

            if (step == FieldStep.None || (step == FieldStep.Promote && await PromotedAsync(logical, state, cancellationToken).ConfigureAwait(false)))
            {
                return FieldReady.Ready;
            }

            if (!await SourceCopyAsync(logical, state).ConfigureAwait(false))
            {
                return FieldReady.Ready;
            }

            return _cache.NoOrigin ? FieldReady.Refused : FieldReady.Delete;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            NoteSourceFailure(ex, state.Direction == MoverPasses.Reverse ? RecordSide.Dst : RecordSide.Src);
            return FieldReady.Refused;
        }
    }

    private async ValueTask<bool> PromotedAsync(string logical, StateRecord state, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < PromotionAttempts; attempt++)
        {
            switch (await _runtime.Witness.PromoteAsync(_group, logical, KeyMoveKind.Hash, state, _promotion, cancellationToken).ConfigureAwait(false))
            {
                case InstancePromotionOutcome.Moved or InstancePromotionOutcome.SourceAbsent or InstancePromotionOutcome.SourceRetired or InstancePromotionOutcome.TargetDiffers:
                    return true;
                case InstancePromotionOutcome.SourceChanged or InstancePromotionOutcome.FenceMoved or InstancePromotionOutcome.MarkerCleaned:
                    continue;
                default:
                    return false;
            }
        }

        return false;
    }

    // Whether the copy a promotion would read is there: a field write must not fork from it.
    private async ValueTask<bool> SourceCopyAsync(string logical, StateRecord state)
    {
        var side = state.Direction == MoverPasses.Reverse ? RecordSide.Dst : RecordSide.Src;
        var witness = _runtime.Witness;
        return await witness.ScriptsOf(side).PlainExistsAsync(witness.Effect(_group, logical, side).Data).ConfigureAwait(false);
    }

    private async ValueTask<WriteResult> RefreshCoreAsync(string key, CacheExpiry expiry, RedisValue[] deleted, HashEntry[] set, CancellationToken cancellationToken)
    {
        if (RefreshLifetimeOf(expiry) is not { } life)
        {
            return WriteOutcome.NotSent;
        }

        using var admission = _runtime.Admit(_group);
        if (admission is null || PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return WriteOutcome.NotSent;
        }

        if (await ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
        {
            return ended;
        }

        try
        {
            return await target.Effects.PlainHashRefreshAsync(target.Data, life, deleted, set).ConfigureAwait(false) ? WriteOutcome.Committed : WriteOutcome.NotSent;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unsettled(ex, target.Side, key, admission);
        }
    }

    private async ValueTask<WriteResult> FillPlainAsync(string key, InstanceHashEffect effect, long life, InstanceAdmission admission, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        if (PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return WriteOutcome.NotSent;
        }

        if (await ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
        {
            return ended.Outcome == WriteOutcome.Unknown ? ended : WriteOutcome.NotSent;
        }

        try
        {
            if (await target.Effects.PlainHashAsync(target.Data, effect, life, onlyIfAbsent: true).ConfigureAwait(false))
            {
                return WriteOutcome.Committed;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unsettled(ex, target.Side, key, admission);
        }

        await KeepWinnerAsync(target, stored).ConfigureAwait(false);
        return WriteOutcome.NotSent;
    }

    // What a fill that lost left on the key, for the router to keep.
    private async ValueTask KeepWinnerAsync(PlainTarget target, HashFillBox<T>? stored)
    {
        if (stored is null)
        {
            return;
        }

        HashRead<T> winner;
        try
        {
            var (entries, left) = await target.Reads.PlainHashGetAsync(target.Data).ConfigureAwait(false);
            winner = HashReads<T>.Interpret(Snap(entries, left), _codec, authoritativeNull: true);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            NoteSourceFailure(ex, target.Side);
            winner = HashRead<T>.Of(ReadOutcome.Unavailable);
        }

        stored.Lost = true;
        stored.CachedEmpty = winner.Stops;
        stored.Stored = winner.Kind == ReadOutcome.Found ? winner.Fields : null;
        stored.StoredExpiration = winner.Expiration;
        stored.Unreadable = winner.Kind == ReadOutcome.Unreadable;
    }

    // The life in milliseconds, MoveScripts.NoExpiry for none; null when the deadline has passed, so nothing is written.
    private long? LifetimeOf(DateTimeOffset? deadline)
    {
        if (deadline is not { } at || at == DateTimeOffset.MaxValue)
        {
            return MoveScripts.NoExpiry;
        }

        var left = (long)Math.Ceiling((at - _clock.GetUtcNow()).TotalMilliseconds);
        return left > 0 ? left : null;
    }

    // A refresh sets a life; one with no deadline or span, or with a life that is over, is not sent.
    private long? RefreshLifetimeOf(CacheExpiry expiry)
    {
        var life = expiry switch
        {
            { Deadline: { } at } => LifetimeOf(at),
            { Relative: { } span } => (long)Math.Ceiling(span.TotalMilliseconds),
            _ => null,
        };
        return life is > 0 ? life : null;
    }

    // The side that holds the cache while no move runs; a write to the destination waits for a durable state, a read of the life does not.
    private PlainTarget? PlainTargetOf(InstanceAdmission admission, string key, CancellationToken cancellationToken, bool reads = false)
    {
        if (cancellationToken.IsCancellationRequested || InstanceWritePrograms.PlainSide(admission.State) is not { } side)
        {
            return null;
        }

        if (side == RecordSide.Dst && !reads && admission.State is { Durable: false })
        {
            return null;
        }

        if (side == RecordSide.Src && !_runtime.Breaker.Admits())
        {
            return null;
        }

        return new PlainTarget(side, _runtime.Writer.ScriptsOf(side), _runtime.Witness.ScriptsOf(side), _runtime.Writer.DataOf(_group, _standardKey(key), side));
    }

    // Done before the sweep, a source copy may still be live: it goes first, under the source identity, as a write does. The result of a step that did not land, else null.
    private async ValueTask<WriteResult?> ClearedAsync(InstanceAdmission admission, string key, CancellationToken cancellationToken)
    {
        if (!BeforeSweep(admission))
        {
            return null;
        }

        var stopped = await _runtime.Writer.ClearSourceAsync(_group, _standardKey(key), admission.State, cancellationToken).ConfigureAwait(false);
        return stopped is { } result ? Typed(key, result, admission) : null;
    }

    private WriteResult Typed(string key, InstanceWriteResult result, InstanceAdmission admission)
    {
        switch (result.Outcome)
        {
            case InstanceWriteOutcome.Applied:
                return WriteOutcome.Committed;
            case InstanceWriteOutcome.Unknown:
                HoldAdmission(key, admission);
                return WriteResult.UnknownWithin(_settleWithin());
            default:
                return WriteOutcome.NotSent;
        }
    }

    // The result of a write that failed on a side: never sent when the command could not have left and no step landed before it, else unknown, which keeps the unit counted.
    private WriteResult Unsettled(Exception exception, RecordSide side, string key, InstanceAdmission admission)
    {
        NoteSourceFailure(exception, side);
        if (!BeforeSweep(admission) && MoveScripts.CheckedWriteWasNotSent(exception))
        {
            return WriteOutcome.NotSent;
        }

        HoldAdmission(key, admission);
        return WriteResult.UnknownWithin(_settleWithin());
    }

    // A command with no identity may land after the node acknowledges the next one, so its unit stays counted for as long as the command can stay in flight.
    private void HoldAdmission(string key, InstanceAdmission admission)
    {
        if (admission.Detach() is not { } unit)
        {
            return;
        }

        var window = _settleWithin();
        if (_holdAdmission is { } hold)
        {
            hold(key, window, unit);
        }
        else
        {
            PendingMutations.ReleaseAdmissionAsync(unit, _clock, _clock.After(window)).Forget();
        }
    }

    private readonly record struct PlainTarget(RecordSide Side, MoveScripts Effects, MoveScripts Reads, RedisKey Data);
}
