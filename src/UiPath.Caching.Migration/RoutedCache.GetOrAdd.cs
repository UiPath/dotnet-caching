using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetOrAddCoreAsync<TArg>(string key, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (plain is null && expiring is null)
        {
            throw new ArgumentNullException(nameof(plain));
        }

        using var admission = Admit(out var route);
        var local = new LocalKey(_registration.Name, key);
        if (TryLocal(local, route, out var hit))
        {
            return hit;
        }

        return await LoadSingleFlightAsync(key, local, route, argument, plain, expiring, expiry, cancellationToken).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> LoadSingleFlightAsync<TArg>(string key, LocalKey local, Route route, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        var retry = default(CancelledLoadRetry);
        while (true)
        {
            var load = new TaskCompletionSource<LoadResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            var mine = new SharedLoad<LoadResult>(load.Task, cancellationToken);
            var flight = _flights.GetOrAdd(key, mine);
            if (!ReferenceEquals(flight, mine))
            {
                var joined = await JoinLoadAsync(flight, local, route, retry, cancellationToken).ConfigureAwait(false);
                if (joined.Loaded)
                {
                    return joined.Value;
                }

                retry = joined.Retry;
                continue;
            }

            LoadResult result;
            try
            {
                result = await LoadAsync(key, local, route, argument, plain, expiring, expiry, cancellationToken).ConfigureAwait(false);
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<LoadResult>>(key, mine));
                load.SetResult(result);
            }
            catch (Exception ex)
            {
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<LoadResult>>(key, mine));
                load.SetException(ex);
                _ = load.Task.Exception;
                throw;
            }

            if (TryConsumeLoad(result, local, route, leader: true, cancellationToken, out var value))
            {
                return value;
            }

            result.Failure?.Throw();
        }
    }

    /// <summary>What a load another caller runs gives a caller that waits for it; not loaded, with the retries left, when this caller loads again: the load was cancelled, or its stale copy expired before this caller could use it.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<(bool Loaded, T? Value, CancelledLoadRetry Retry)> JoinLoadAsync(SharedLoad<LoadResult> flight, LocalKey local, Route route, CancelledLoadRetry retry, CancellationToken cancellationToken)
    {
        try
        {
            var result = await flight.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (TryConsumeLoad(result, local, route, leader: false, cancellationToken, out var value))
            {
                return (true, value, retry);
            }

            return result.HandedOff is { } handedOff
                ? (true, await handedOff.WaitAsync(cancellationToken).ConfigureAwait(false), retry)
                : (false, null, retry);
        }
        catch (Exception ex) when (retry.Allows(ex, cancellationToken, flight.LeaderToken))
        {
            return (false, null, retry.NextAfter(flight.LeaderToken));
        }
    }

    private bool TryConsumeLoad(LoadResult load, LocalKey key, Route route, bool leader, CancellationToken token, out T? value)
    {
        if (load.Stale is null)
        {
            value = load.Value;
            return true;
        }

        if (leader && load.Failure is null)
        {
            // The leader checked the candidate before handing off its original factory.
            token.ThrowIfCancellationRequested();
            value = load.Stale.Value;
        }
        else if (!TryServeSourceStale(load.Stale, key, load.Mark, pointRead: false, token, out value))
        {
            return false;
        }

        RouterTelemetry.CountStale(_registration.Name, _registration.Group, route);
        return true;
    }

    private readonly record struct LoadResult(T? Value, SourceStaleCandidate<T>? Stale = null, FillMark Mark = default, ExceptionDispatchInfo? Failure = null, Task<T?>? HandedOff = null);
}
