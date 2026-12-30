using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

// A whole write or delete runs the writer's program of the state. A merge or a field delete needs the whole hash where it lands, so in a two-copy state the
// source copy is promoted first, or proven absent. When neither holds, the write becomes a whole-key delete for a cache with an origin, which reloads,
// and is not sent for a cache without one. The refresh and the life read run on the side that holds the cache, and the fill has a form of its own in each state.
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
        IdentityChanged,
        ExitFenced,
    }

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        if (_steps.LifetimeOf(options.Deadline) is not { } life)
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
        return LeasedAsync(lease, WriteAsync(key, new InstanceHashEffect(op, Pairs(entries)), life, options.Deadline, cancellationToken));
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
        WriteAsync(key, null, MoveScripts.NoExpiry, null, cancellationToken);

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        return fields.Length == 0
            ? new ValueTask<WriteResult>(WriteOutcome.Committed)
            : WriteAsync(key, new InstanceHashEffect(InstanceHashOp.DeleteFields, [.. fields.Select(static field => (RedisValue)field)]), MoveScripts.NoExpiry, null, cancellationToken);
    }

    // The conditional writes run where the cache lives on one copy: off, and done after the sweep. While the move writes two copies the condition cannot be held through both
    // steps, so the call is not sent and answers that it is unavailable; the caller's retry finds the move finished or the state changed.
    public ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);

        // No fields is a guarded change of the lifetime alone: nothing is encoded, so no metadata marker is written over the hash's own.
        if (fields.Count == 0)
        {
            return WriteIfAsync(key, guardField, guardValue, new InstanceHashEffect(InstanceHashOp.Merge, []), options, cancellationToken);
        }

        var entries = _codec.EncodeFields(fields, null, out var lease);
        return LeasedAsync(lease, WriteIfAsync(key, guardField, guardValue, new InstanceHashEffect(InstanceHashOp.Merge, Pairs(entries)), options, cancellationToken));
    }

    public ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, T? guardValue, CancellationToken cancellationToken) =>
        WriteIfAsync(key, guardField, guardValue, null, default, cancellationToken);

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
            if (_steps.LifetimeOf(options.Deadline) is not { } life || entries.Count == 0)
            {
                return WriteOutcome.NotSent;
            }

            WriteResult result;
            string? notStored;
            using (var admission = _runtime.Admit(_group))
            {
                if (admission is null)
                {
                    return WriteOutcome.NotSent;
                }

                // Under the admitted state, before a path is chosen: a read of two copies holds the fill to its identity, also once the move has ended.
                notStored = FillNotStored.Refusal(admission.State, stored?.Evidence);
                (result, notStored) = notStored is null
                    ? await FillUnderAsync(admission, key, new InstanceHashEffect(InstanceHashOp.Replace, Pairs(entries)), life, stored, cancellationToken).ConfigureAwait(false)
                    : (WriteOutcome.NotSent, notStored);
            }

            if (notStored is not null)
            {
                KeyMoveTelemetry.CountFillNotStored(_group, notStored);
            }

            if (stored is not null && notStored == FillNotStored.Overtaken)
            {
                // After the unit of the fill has ended, as this read may wait for the node to catch up with the move.
                KeepWinner(stored, await ReadAsync(key, null, cancellationToken).ConfigureAwait(false));
            }

            return result;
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

    // What a fill that lost left on the key, for the router to keep.
    private static void KeepWinner(HashFillBox<T> stored, HashRead<T> winner)
    {
        stored.Lost = true;
        stored.CachedEmpty = winner.Stops;
        stored.Stored = winner.Kind == ReadOutcome.Found ? winner.Fields : null;
        stored.StoredExpiration = winner.Expiration;
        stored.Unreadable = winner.Kind == ReadOutcome.Unreadable;
    }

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

    // The effect, or a key delete when it is null, under the adopted state. A write that a stage change stopped waits for the new state and runs again as a new one, from the effect it was given.
    private async ValueTask<WriteResult> WriteAsync(string key, InstanceHashEffect? effect, long life, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        InstanceWriteWait? wait = null;
        var deleted = false;
        while (true)
        {
            using var admission = _runtime.Admit(_group);
            InstanceWriteResult? stopped = null;
            if (admission is not null)
            {
                var logical = _standardKey(key);
                var ready = await ReadyAsync(logical, effect, admission.State, cancellationToken).ConfigureAwait(false);
                var result = await SendAsync(logical, ready, effect, life, admission.State, cancellationToken).ConfigureAwait(false);
                if (!InstanceWriteWait.Stopped(result))
                {
                    return _steps.Typed(key, result, admission, wait);
                }

                stopped = result;
                deleted |= ready == FieldReady.Delete && result.Outcome == InstanceWriteOutcome.Unknown;
                admission.Dispose();
            }
            else if (!MayCatchUp())
            {
                return _steps.Unfinished(wait);
            }

            wait ??= new InstanceWriteWait(_runtime, _group, _cache, _clock);
            if (!await wait.RunsAgainAsync(stopped, admission?.State, cancellationToken).ConfigureAwait(false))
            {
                return _steps.Unfinished(wait);
            }

            // After a run that may have deleted the key, the fields alone would be a hash with the others missing.
            (effect, life) = _steps.LifetimeOf(deadline) is { } left && !deleted ? (effect, left) : (null, MoveScripts.NoExpiry);
        }
    }

    // The writer refuses a write under a pending state, one the state closes first, before it sends anything.
    private ValueTask<FieldReady> ReadyAsync(string logical, InstanceHashEffect? effect, StateRecord state, CancellationToken cancellationToken) =>
        effect is { Whole: false } && (state.Durable || state.State == KeyMoveStates.Off) ? FieldWriteReadyAsync(logical, state, cancellationToken) : new ValueTask<FieldReady>(FieldReady.Ready);

    // A field write that deletes runs the same program and checks as a key delete, so both copies go and a read loads the hash again from the origin.
    private Task<InstanceWriteResult> SendAsync(string logical, FieldReady ready, InstanceHashEffect? effect, long life, StateRecord state, CancellationToken cancellationToken) => ready switch
    {
        FieldReady.Refused => Task.FromResult(new InstanceWriteResult(InstanceWriteOutcome.NotSent)),
        FieldReady.IdentityChanged => Task.FromResult(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.IdentityChanged)),
        FieldReady.ExitFenced => Task.FromResult(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced)),
        FieldReady.Delete => _runtime.Writer.WriteHashAsync(_group, logical, _cache, state, null, MoveScripts.NoExpiry, cancellationToken),
        _ => _runtime.Writer.WriteHashAsync(_group, logical, _cache, state, effect, life, cancellationToken),
    };

    // The guard bytes are the guard value in the format the copy holds its fields in, which the codec encodes as it does the value of a field of a write; the name is checked as a read checks it.
    // The life is taken from the options here, after the guard is encoded, as late as the client can: a relative one counts from here, and an absolute one goes to the server as it is, so the
    // server judges it on its own clock. A deadline that passed by now makes the call a delete under the same guard; a merge that named no expiry keeps the life the hash has, and one that asked for none takes it off.
    private async ValueTask<WriteResult> WriteIfAsync(string key, string guardField, T? guardValue, InstanceHashEffect? effect, HashWriteOptions options, CancellationToken cancellationToken)
    {
        var stored = _codec.EncodeGuard(guardField, guardValue, out var guardLease);
        using (guardLease)
        {
            RedisValue guard = stored.Value;
            if (guard.IsNull)
            {
                return new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true };
            }

            using var admission = _runtime.Admit(_group);
            if (admission is null)
            {
                return WriteOutcome.NotSent;
            }

            var (life, absolute) = ConditionalLifetime.Of(ref effect, options, _clock);
            var result = await _runtime.Writer.WriteHashIfAsync(_group, _standardKey(key), _cache, admission.State, guardField, guard, effect, life, absolute, cancellationToken).ConfigureAwait(false);
            if (result is { Outcome: InstanceWriteOutcome.NotSent, Reason: InstanceWriteResult.ConditionNotMet })
            {
                return new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true };
            }

            return result is { Outcome: InstanceWriteOutcome.NotSent, Reason: InstanceWriteResult.ConditionUnsupported }
                ? new WriteResult(WriteOutcome.NotSent) { ConditionUnavailable = true }
                : _steps.Typed(key, result, admission);
        }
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

            return _cache.NoOrigin ? await RefusedUnderAsync(logical, state).ConfigureAwait(false) : FieldReady.Delete;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _steps.NoteSourceFailure(ex, state.Direction == MoverPasses.Reverse ? RecordSide.Dst : RecordSide.Src);
            return FieldReady.Refused;
        }
    }

    // A source copy that is left refuses the write only while its state stands. The source control takes the exit fence first and a newer identity last, so it is asked first.
    private async ValueTask<FieldReady> RefusedUnderAsync(string logical, StateRecord state)
    {
        try
        {
            var source = await _runtime.Witness.ControlStandingAsync(RecordSide.Src, _group, logical, state.Id).ConfigureAwait(false);
            var standing = source == MoveScripts.Written ? await _runtime.Witness.ControlStandingAsync(RecordSide.Dst, _group, logical, state.Id).ConfigureAwait(false) : source;
            return standing switch
            {
                MoveScripts.ExitFenced => FieldReady.ExitFenced,
                MoveScripts.IdentityMismatch => FieldReady.IdentityChanged,
                _ => FieldReady.Refused,
            };
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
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
        if (_steps.RefreshLifetimeOf(expiry) is not { } life)
        {
            return WriteOutcome.NotSent;
        }

        using var admission = _runtime.Admit(_group);
        if (admission is null || _steps.PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return WriteOutcome.NotSent;
        }

        if (await _steps.ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
        {
            return ended;
        }

        try
        {
            return await target.Effects.PlainHashRefreshAsync(target.Data, life, deleted, set).ConfigureAwait(false) ? WriteOutcome.Committed : WriteOutcome.NotSent;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return _steps.Unsettled(ex, target.Side, key, admission);
        }
    }

    // The form of the state, and the reason a two-copy state did not store the hash. Evidence that was not refused is of this state, so the state has two copies.
    private async ValueTask<(WriteResult Result, string? NotStored)> FillUnderAsync(
        InstanceAdmission admission, string key, InstanceHashEffect effect, long life, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        var state = admission.State;
        if (stored?.Evidence is { } evidence)
        {
            var filled = await _runtime.Writer.FillCopiesAsync(new FillTarget(_group, _standardKey(key), _cache, state, evidence), RedisValue.Null, effect, life, cancellationToken).ConfigureAwait(false);
            return (_steps.Typed(key, filled, admission), FillNotStored.ReasonOf(filled));
        }

        if (state is { Direction: not MoverPasses.Reverse, State: KeyMoveStates.Preparing or KeyMoveStates.Switching })
        {
            var written = await _runtime.Writer.FillHashAsync(_group, _standardKey(key), _cache, state, effect, life, cancellationToken).ConfigureAwait(false);
            return (_steps.Typed(key, written, admission), null);
        }

        return (await FillPlainAsync(key, effect, life, admission, stored, cancellationToken).ConfigureAwait(false), null);
    }

    private async ValueTask<WriteResult> FillPlainAsync(string key, InstanceHashEffect effect, long life, InstanceAdmission admission, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        if (_steps.PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return WriteOutcome.NotSent;
        }

        if (await _steps.ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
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
            return _steps.Unsettled(ex, target.Side, key, admission);
        }

        await KeepWinnerAsync(target, stored).ConfigureAwait(false);
        return WriteOutcome.NotSent;
    }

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
            _steps.NoteSourceFailure(ex, target.Side);
            winner = HashRead<T>.Of(ReadOutcome.Unavailable);
        }

        KeepWinner(stored, winner);
    }
}
