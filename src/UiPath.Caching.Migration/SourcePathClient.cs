using System.Runtime.CompilerServices;

namespace UiPath.Caching.Migration;

internal sealed class SourcePathClient<T>(ISourceCache<T> source, TimeProvider clock, bool cacheNulls = false, CachePolicy? policy = null) : IPathClient<T>
    where T : class
{
    private readonly IInPlaceSourceCache<T>? _inPlaceSource = source as IInPlaceSourceCache<T>;

    public TimeSpan? SettleWithin => (_inPlaceSource as IKeyMoveSource<T>)?.SettleWithin;

    public ValueTask<PathRead<T>> ReadAsync(string key, CancellationToken cancellationToken) =>
        _inPlaceSource is { } adapter
            ? ReadSnapshotAsync(adapter, key, cancellationToken)
            : ReadLegacyAsync(key, cancellationToken);

    public PathRead<T> Interpret(SourceSnapshot<T> snapshot)
    {
        var read = InterpretValue(snapshot.Read);
        if (read.Kind != ReadOutcome.Found || snapshot.Validity is not { } validity)
        {
            return read;
        }

        return SourceStaleCandidate<T>.Interpret(read, validity, clock.GetUtcNow(), StaleCopy.Wanted(policy));
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<WriteResult> SetAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        try
        {
            return await source.SetAsync(key, value, deadline is { } at ? CacheExpiry.At(at) : CacheExpiry.Default, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<AddResult> TryCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        try
        {
            return await source.TryAddAsync(key, value, deadline is { } at ? CacheExpiry.At(at) : CacheExpiry.Default, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return AddOutcome.Unknown;
        }
    }

    public ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken) =>
        _inPlaceSource is not null
            ? FillInPlaceAsync(key, value, deadline, stored, cancellationToken)
            : SetAsync(key, value, deadline, cancellationToken);

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            return await source.RemoveAsync(key, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        if (_inPlaceSource is not { } adapter)
        {
            throw new NotSupportedException("This client has no refresh.");
        }

        var now = clock.GetUtcNow();
        var deadline = expiry.Deadline ?? clock.ToDateTimeOffset(expiry.Relative);
        if (deadline <= now)
        {
            // An expired refresh is an idempotent eviction, including invalidating warm peer copies.
            return await RemoveAsync(key, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            return await adapter.RefreshAsync(key, deadline == DateTimeOffset.MaxValue ? CacheExpiry.Default : CacheExpiry.At(deadline), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested))
        {
            return WriteOutcome.Unknown;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<PathRead<T>> ReadLegacyAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            return InterpretValue(await source.GetAsync(key, cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }
    }

    private async ValueTask<PathRead<T>> ReadSnapshotAsync(IInPlaceSourceCache<T> adapter, string key, CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var snapshot = await adapter.ReadSnapshotAsync(key, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return Interpret(snapshot);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested))
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }
    }

    private PathRead<T> InterpretValue(SourceRead<T> read)
    {
        if (read.Kind != ReadOutcome.Found)
        {
            return PathRead<T>.Of(read.Kind);
        }

        return read.Value is not null || cacheNulls
            ? new PathRead<T>(ReadOutcome.Found, read.Value, null)
            : PathRead<T>.Of(ReadOutcome.Absent);
    }

    private async ValueTask<WriteResult> FillInPlaceAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken)
    {
        var result = await TryCreateAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        if (result.Outcome == AddOutcome.Exists && stored is not null)
        {
            stored.Lost = true;
            var winner = await ReadAsync(key, cancellationToken).ConfigureAwait(false);
            stored.Stored = winner.Value;
            stored.CachedNull = winner.Kind == ReadOutcome.Found && winner.Value is null;
            stored.StoredExpiration = winner.Expiration;
        }

        return result.Outcome switch
        {
            AddOutcome.Added => WriteOutcome.Committed,
            AddOutcome.Exists or AddOutcome.NotSent => WriteOutcome.NotSent,
            _ => new WriteResult(WriteOutcome.Unknown, result.SettleWithin),
        };
    }
}
