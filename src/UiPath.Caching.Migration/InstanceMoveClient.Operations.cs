using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

// The conditional writes, the fill, the refresh and the life reads. They run on the plain path of the side that holds the cache, which is the source before the move
// starts and the destination once it is done, and are refused while the move runs.
internal sealed partial class InstanceMoveClient<T>
{
    private const int SwapAttempts = 16;

    public async ValueTask<AddResult> TryCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (LifetimeOf(deadline) is not { } life)
        {
            return AddOutcome.NotSent;
        }

        using var admission = _runtime.Admit(_group);
        if (admission is null || PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return AddOutcome.NotSent;
        }

        if (await ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
        {
            return ended.Outcome == WriteOutcome.Unknown ? AddResult.UnknownWithin(_settleWithin()) : AddOutcome.NotSent;
        }

        try
        {
            return await target.Effects.PlainSetIfAbsentAsync(target.Data, _codec.Encode(value), life).ConfigureAwait(false) ? AddOutcome.Added : AddOutcome.Exists;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unsettled(ex, target.Side, key, admission).Outcome == WriteOutcome.NotSent ? AddOutcome.NotSent : AddResult.UnknownWithin(_settleWithin());
        }
    }

    /// <summary>A null value is refused with nothing sent, as the key move client refuses it; this holds for the other conditional forms too.</summary>
    public async ValueTask<TryAddResult<T>> TryAddAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        var refused = TryAddResult<T>.Failed(WriteOutcome.NotSent);
        if (value is null)
        {
            return refused;
        }

        var created = await TryCreateAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        return created.Outcome switch
        {
            AddOutcome.Added => TryAddResult<T>.Created,
            AddOutcome.Exists => TryAddResult<T>.Exists(null),
            AddOutcome.Unknown => TryAddResult<T>.Failed(WriteResult.UnknownWithin(_settleWithin())),
            _ => refused,
        };
    }

    public async ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken)
    {
        if (FillsOnSource(_runtime.State(_group)))
        {
            return await WriteAsync(key, _codec.Encode(value), deadline, fill: true, cancellationToken).ConfigureAwait(false);
        }

        var created = await TryCreateAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        switch (created.Outcome)
        {
            case AddOutcome.Added:
                return WriteOutcome.Committed;
            case AddOutcome.Exists:
                await KeepWinnerAsync(key, stored, cancellationToken).ConfigureAwait(false);
                return WriteOutcome.NotSent;
            case AddOutcome.Unknown:
                return WriteResult.UnknownWithin(_settleWithin());
            default:
                return WriteOutcome.NotSent;
        }
    }

    public async ValueTask<FillResult<T>> TryFillAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (value is null)
        {
            return default;
        }

        var created = await TryCreateAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        if (created.Outcome == AddOutcome.Added)
        {
            return new FillResult<T>(FillOutcome.Added, null, deadline);
        }

        if (created.Outcome != AddOutcome.Exists)
        {
            return default;
        }

        var winner = await ReadWinnerAsync(key, cancellationToken).ConfigureAwait(false);
        return winner.Read.Kind switch
        {
            ReadOutcome.Found => new FillResult<T>(FillOutcome.Existed, winner.Read.Value, winner.Expiration),
            ReadOutcome.Unreadable => new FillResult<T>(FillOutcome.Unreadable, null),
            _ => default,
        };
    }

    public async ValueTask<SwapResult<T>> SetIfChangedAsync(string key, T? value, IEqualityComparer<T> comparer, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        var refused = new SwapResult<T>(default, WriteOutcome.NotSent);
        if (value is null || LifetimeOf(deadline) is not { } life)
        {
            return refused;
        }

        using var admission = _runtime.Admit(_group);
        if (admission is null || PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return refused;
        }

        if (await ClearedAsync(admission, key, cancellationToken).ConfigureAwait(false) is { } ended)
        {
            return new SwapResult<T>(default, ended);
        }

        var bytes = _codec.Encode(value);
        try
        {
            for (var attempt = 0; attempt < SwapAttempts; attempt++)
            {
                if (await SwapOnceAsync(target, value, bytes, comparer, life).ConfigureAwait(false) is { } swapped)
                {
                    return swapped;
                }
            }

            // Every attempt lost to a concurrent write, so nothing of this call landed.
            return refused;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new SwapResult<T>(default, Unsettled(ex, target.Side, key, admission));
        }
    }

    public async ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken)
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
            return await target.Effects.PlainExpireAsync(target.Data, life).ConfigureAwait(false) ? WriteOutcome.Committed : WriteOutcome.NotSent;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Unsettled(ex, target.Side, key, admission);
        }
    }

    public async ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null || PlainTargetOf(admission, key, cancellationToken, reads: true) is not { } target)
        {
            return null;
        }

        try
        {
            return await target.Reads.PlainTimeToLiveAsync(target.Data).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            NoteSourceFailure(ex, target.Side);
            return null;
        }
    }

    public async ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) =>
        await TimeToLiveAsync(key, cancellationToken).ConfigureAwait(false) is { } left ? _clock.GetUtcNow() + left : null;

    private static bool BeforeSweep(InstanceAdmission admission) => admission.State is { State: KeyMoveStates.Done } state && state.Swept != state.Id;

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

    // A write to the destination waits for a durable state, as a set does; a read of the life does not.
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

        var logical = _standardKey(key);
        return new PlainTarget(side, _runtime.Writer.ScriptsOf(side), _runtime.Witness.ScriptsOf(side), _runtime.Writer.DataOf(_group, logical, side));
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

    private void NoteSourceFailure(Exception exception, RecordSide side)
    {
        if (side == RecordSide.Src && exception is RedisConnectionException or TimeoutException)
        {
            _runtime.Breaker.Failed();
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

    // Null when a concurrent write changed the key between the read and the write, so the swap is tried again.
    private async Task<SwapResult<T>?> SwapOnceAsync(PlainTarget target, T value, byte[] bytes, IEqualityComparer<T> comparer, long life)
    {
        var current = await target.Effects.PlainGetAsync(target.Data).ConfigureAwait(false);
        if (current.IsNull)
        {
            return await target.Effects.PlainSetIfAbsentAsync(target.Data, bytes, life).ConfigureAwait(false)
                ? new SwapResult<T>(new ChangeResult<T>(ChangeOutcome.Filled, value), WriteOutcome.Committed)
                : null;
        }

        var held = Interpret(current);
        if (held.Kind == ReadOutcome.Found && held.Value is { } existing && comparer.Equals(existing, value))
        {
            return new SwapResult<T>(new ChangeResult<T>(ChangeOutcome.Unchanged, existing), WriteOutcome.NotSent);
        }

        return await target.Effects.PlainSwapAsync(target.Data, current, bytes, life).ConfigureAwait(false)
            ? new SwapResult<T>(new ChangeResult<T>(ChangeOutcome.Replaced, value), WriteOutcome.Committed)
            : null;
    }

    // What a fill that lost left on the key, for the router to keep: a value or bytes no codec reads, and nothing when the key is gone again.
    private async ValueTask KeepWinnerAsync(string key, FillBox<T>? stored, CancellationToken cancellationToken)
    {
        if (stored is null)
        {
            return;
        }

        stored.Lost = true;
        stored.Uncached = true;
        var winner = await ReadWinnerAsync(key, cancellationToken).ConfigureAwait(false);
        stored.StoredExpiration = winner.Expiration;
        switch (winner.Read.Kind)
        {
            case ReadOutcome.Found:
                stored.Stored = winner.Read.Value;
                break;
            case ReadOutcome.Unreadable:
                stored.Unreadable = true;
                break;
        }
    }

    // The value of the key on the side that holds the cache, with its expiration; Unavailable when it could not be read.
    private async ValueTask<(PathRead<T> Read, DateTimeOffset? Expiration)> ReadWinnerAsync(string key, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null || PlainTargetOf(admission, key, cancellationToken) is not { } target)
        {
            return (PathRead<T>.Of(ReadOutcome.Unavailable), null);
        }

        try
        {
            var value = target.Reads.PlainGetAsync(target.Data);
            var left = target.Reads.PlainTimeToLiveAsync(target.Data);
            await Task.WhenAll(value, left).ConfigureAwait(false);
            return (Interpret(await value.ConfigureAwait(false)), await left.ConfigureAwait(false) is { } span ? _clock.GetUtcNow() + span : null);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            NoteSourceFailure(ex, target.Side);
            return (PathRead<T>.Of(ReadOutcome.Unavailable), null);
        }
    }

    private readonly record struct PlainTarget(RecordSide Side, MoveScripts Effects, MoveScripts Reads, RedisKey Data);
}
