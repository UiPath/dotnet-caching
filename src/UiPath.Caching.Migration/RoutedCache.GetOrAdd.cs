using System.Runtime.CompilerServices;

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
        while (true)
        {
            var load = new TaskCompletionSource<T?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var mine = new SharedLoad<T?>(load.Task, cancellationToken);
            var flight = _flights.GetOrAdd(key, mine);
            if (!ReferenceEquals(flight, mine))
            {
                try
                {
                    return await flight.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && flight.LeaderToken.IsCancellationRequested)
                {
                    // The caller that ran the load was cancelled and this one is not, so it loads for itself.
                    continue;
                }
            }

            try
            {
                var value = await LoadAsync(key, local, route, argument, plain, expiring, expiry, cancellationToken).ConfigureAwait(false);
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<T?>>(key, mine));
                load.SetResult(value);
                return value;
            }
            catch (Exception ex)
            {
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<T?>>(key, mine));
                load.SetException(ex);
                _ = load.Task.Exception;
                throw;
            }
        }
    }
}
