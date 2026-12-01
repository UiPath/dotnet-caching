namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    private static Func<CancellationToken, Task<T?>> Factory<TArg>(TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, out Func<CacheExpiry>? late)
    {
        if (expiring is null)
        {
            late = null;
            return token => (plain ?? throw new InvalidOperationException("A fill generator is required."))(argument, token);
        }

        CacheExpiry made = default;
        late = () => made;
        return async token =>
        {
            var generated = await expiring(argument, token).ConfigureAwait(false);
            made = generated.Expiration is { } at ? CacheExpiry.At(at) : default;
            return generated.Value;
        };
    }

    private ValueTask<T?> GetOrAddCoreAsync<TArg>(string key, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken cancellationToken) =>
        GetOrAddCoreAsync(key, argument, plain, expiring, expiry, null, cancellationToken);

    /// <summary>A read of the key that loads it on a miss; the closure is made after the local tier has answered, so a hit allocates none.</summary>
    /// <param name="budget">A blocking caller's budget, started once the local tier has missed; null for an async caller.</param>
    private async ValueTask<T?> GetOrAddCoreAsync<TArg>(string key, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, SyncBudget? budget, CancellationToken cancellationToken)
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

        if (budget is not null)
        {
            cancellationToken = budget.Start(route);
        }

        return await LoadSingleFlightAsync(key, local, route, argument, plain, expiring, expiry, budget, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<T?> LoadSingleFlightAsync<TArg>(string key, LocalKey local, Route route, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, SyncBudget? budget, CancellationToken cancellationToken)
    {
        // A generator that names the life of what it made: the life is known only after it ran, so the write asks for it then, through the late expiry.
        var factory = Factory(argument, plain, expiring, out var late);
        while (true)
        {
            var mine = new SharedLoad<T?>(cancellationToken);
            var flight = _flights.GetOrAdd(key, mine);
            if (!ReferenceEquals(flight, mine))
            {
                flight.Join(budget);
                try
                {
                    return await flight.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && flight.LeaderToken.IsCancellationRequested)
                {
                    // The caller that ran the load was cancelled and this one is not, so it loads for itself.
                    continue;
                }
                finally
                {
                    flight.Leave(budget);
                }
            }

            try
            {
                var value = await LoadAsync(key, local, route, factory, expiry, late, mine, budget, cancellationToken).ConfigureAwait(false);
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<T?>>(key, mine));
                mine.SetResult(value);
                return value;
            }
            catch (OperationCanceledException) when (budget is not null && budget.TryTakeMade(out var kept))
            {
                // The write after the generator ran out of the budget: the value made is the answer, for the waiters too.
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<T?>>(key, mine));
                mine.SetResult((T?)kept);
                return (T?)kept;
            }
            catch (Exception ex)
            {
                _flights.TryRemove(new KeyValuePair<string, SharedLoad<T?>>(key, mine));
                mine.SetException(ex);
                _ = mine.Task.Exception;
                throw;
            }
        }
    }
}
