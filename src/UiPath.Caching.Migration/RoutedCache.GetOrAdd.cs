using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    private ValueTask<T?> GetOrAddCoreAsync<TArg>(string key, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken cancellationToken) =>
        GetOrAddCoreAsync(key, argument, plain, expiring, expiry, BatchFill.None, cancellationToken);

    // A value that is already made is stored by the same fill; its generator has run, so the store takes no origin slot.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetOrAddCoreAsync<TArg>(string key, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, BatchFill batch, CancellationToken cancellationToken)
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

        return await LoadSingleFlightAsync(key, local, route, argument, plain, expiring, expiry, batch, cancellationToken).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> LoadSingleFlightAsync<TArg>(string key, LocalKey local, Route route, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, BatchFill batch, CancellationToken cancellationToken)
    {
        while (true)
        {
            var load = new TaskCompletionSource<LoadResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            var mine = new SharedLoad<LoadResult>(load.Task, cancellationToken);
            var flight = _flights.GetOrAdd(key, mine);
            var lead = ReferenceEquals(flight, mine);
            LoadResult result;
            try
            {
                if (lead)
                {
                    result = await LoadAsync(key, local, route, argument, plain, expiring, expiry, batch, cancellationToken).ConfigureAwait(false);
                    _flights.TryRemove(new KeyValuePair<string, SharedLoad<LoadResult>>(key, mine));
                    load.SetResult(result);
                }
                else
                {
                    result = await flight.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (!lead && !cancellationToken.IsCancellationRequested && flight.LeaderToken.IsCancellationRequested)
            {
                // A caller whose leader was cancelled can run its own factory.
                continue;
            }
            catch (Exception ex) when (lead)
            {
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<LoadResult>>(key, mine));
                load.SetException(ex);
                _ = load.Task.Exception;
                throw;
            }

            if (TryConsumeLoad(result, local, route, lead, cancellationToken, out var value))
            {
                return value;
            }

            if (result.HandedOff is { } handedOff)
            {
                return await handedOff.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            if (lead)
            {
                result.Failure?.Throw();
            }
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
