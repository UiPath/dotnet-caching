namespace UiPath.Caching.Migration;

// A blocking read waits on the caller's thread for at most the source timeout of Redis work, the other client's retry included; the generator's time is not counted.
internal sealed partial class RoutedCache<T> : ISyncReadCache<T>
{
    T? ISyncReadCache<T>.Get(CacheKey cacheKey, CancellationToken token)
    {
        var key = KeyOf(cacheKey);
        if (TryLocalHit(key, out var hit))
        {
            return hit;
        }

        using var budget = NewBudget(token);
        try
        {
            return budget.Wait(TryGetCoreAsync(key, budget, token));
        }
        catch (OperationCanceledException cancelled) when (budget.RanOut)
        {
            // Out of time: the library path fails as unavailable, the source path fails open as the older client does.
            CountExhausted(budget);
            return budget.Path == RoutePath.Library ? throw OutOfTime(cancelled) : null;
        }
    }

    T? ISyncReadCache<T>.GetOrAdd(CacheKey cacheKey, Func<T?> generator, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(generator);
        var key = KeyOf(cacheKey);
        if (TryLocalHit(key, out var hit))
        {
            return hit;
        }

        using var budget = NewBudget(token);
        try
        {
            return budget.Wait(GetOrAddCoreAsync(key, (budget, generator), GenerateWithin, null, default, budget, token));
        }
        catch (OperationCanceledException) when (budget.TryTakeMade(out var kept))
        {
            // Out of time on the write after the generator: the value made is the answer, and the write is settled when it ends.
            CountExhausted(budget);
            return (T?)kept;
        }
        catch (OperationCanceledException cancelled) when (budget.RanOut)
        {
            // Out of time before the generator ran: no generator on the library path, the caller's own run on the source path.
            CountExhausted(budget);
            return budget.Path == RoutePath.Library ? throw OutOfTime(cancelled) : generator();
        }
    }

    // The load has claimed the budget before it calls this, so the generator runs only for a caller still waiting.
    private static Task<T?> GenerateWithin((SyncBudget Budget, Func<T?> Generator) call, CancellationToken token)
    {
        var made = call.Generator();
        call.Budget.Made(made);
        return Task.FromResult(made);
    }

    /// <summary>The local tier answers before a budget exists, so a blocking hit allocates no more than the async hit; a miss is read again under the call's own admission.</summary>
    private bool TryLocalHit(string key, out T? value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        using var admission = Admit(out var route);
        return TryLocal(new LocalKey(_registration.Name, key), route, out value);
    }

    private SyncBudget NewBudget(CancellationToken token)
    {
        var budget = new SyncBudget(_core.Clock, _core.SourceTimeout, token);
        _core.SyncBudgetMade?.Invoke(budget);
        return budget;
    }

    private void CountExhausted(SyncBudget budget) => RouterTelemetry.CountSyncBudgetExhausted(_registration.Name, _registration.Group, budget.Route);

    private CacheUnavailableException OutOfTime(OperationCanceledException cancelled) =>
        new($"Cache '{_registration.Name}' did not answer within the source timeout of {_core.SourceTimeout}.", cancelled);
}
