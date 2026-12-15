namespace UiPath.Caching.Migration.Tests.Support.SurfaceRules;

/// <summary>One call of every member of <see cref="ICache{T}"/> that has a rule, answered as a word of <see cref="SurfaceResults"/>.</summary>
internal static class CacheMemberCalls
{
    public static IReadOnlyDictionary<string, Func<ICache<Item>, SurfaceProbe, CancellationToken, Task<string>>> Table { get; } = Build();

    /// <summary>The members that run the caller's generator on a miss.</summary>
    public static bool RunsGenerator(string member) => member.StartsWith("GetOrAdd", StringComparison.Ordinal);

    private static Dictionary<string, Func<ICache<Item>, SurfaceProbe, CancellationToken, Task<string>>> Build()
    {
        var comparer = EqualityComparer<Item>.Default;
        return new Dictionary<string, Func<ICache<Item>, SurfaceProbe, CancellationToken, Task<string>>>(StringComparer.Ordinal)
        {
            ["ContainsAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.ContainsAsync(p.Key, t)),
            ["ExpireTimeAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.OfExpiry(await c.ExpireTimeAsync(p.Key, t)),
            ["GetAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetAsync(p.Key, t)),
            ["GetAsync(CacheKey[], CancellationToken)"] = async (c, p, t) => SurfaceResults.Of((await c.GetAsync([p.Key], t)).Select(r => r.Value)),
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<T>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.Make, t)),
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<T>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.Make, p.At, t)),
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<T>>, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.Make, SurfaceProbe.Life, t)),
            ["GetOrAddAsync<TState,TArg>(KeyValuePair<CacheKey,TState>[], TArg, Func<TArg,TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string, int>(Entries(p), 1, (_, states, token) => p.MakeMany(states, token), t)),
            ["GetOrAddAsync<TState,TArg>(KeyValuePair<CacheKey,TState>[], TArg, Func<TArg,TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string, int>(Entries(p), 1, (_, states, token) => p.MakeMany(states, token), p.At, t)),
            ["GetOrAddAsync<TState,TArg>(KeyValuePair<CacheKey,TState>[], TArg, Func<TArg,TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, TimeSpan, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string, int>(Entries(p), 1, (_, states, token) => p.MakeMany(states, token), SurfaceProbe.Life, t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<T>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.Make(token), t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<T>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.Make(token), p.At, t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<T>>, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.Make(token), SurfaceProbe.Life, t)),
            ["GetOrAddAsync<TState>(KeyValuePair<CacheKey,TState>[], Func<TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string>(Entries(p), p.MakeMany, t)),
            ["GetOrAddAsync<TState>(KeyValuePair<CacheKey,TState>[], Func<TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string>(Entries(p), p.MakeMany, p.At, t)),
            ["GetOrAddAsync<TState>(KeyValuePair<CacheKey,TState>[], Func<TState[],CancellationToken,Task<KeyValuePair<TState,T>[]>>, TimeSpan, CancellationToken)"] = async (c, p, t) => Many(await c.GetOrAddAsync<string>(Entries(p), p.MakeMany, SurfaceProbe.Life, t)),
            ["GetOrAddWithExpirationAsync(CacheKey, Func<CancellationToken,Task<GeneratedValue<T>>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddWithExpirationAsync(p.Key, p.MakeExpiring, t)),
            ["GetOrAddWithExpirationAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<GeneratedValue<T>>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddWithExpirationAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.MakeExpiring(token), t)),
            ["Name"] = (c, _, _) => Task.FromResult(c.Name.Length > 0 ? SurfaceResults.Name : string.Empty),
            ["RefreshAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, t)),
            ["RefreshAsync(CacheKey, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, p.At, t)),
            ["RefreshAsync(CacheKey, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, SurfaceProbe.Life, t)),
            ["RemoveAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RemoveAsync(p.Key, t)),
            ["RemoveAsync(CacheKey[], CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RemoveAsync([p.Key], t)),
            ["SetAsync(CacheKey, T, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Value, t)),
            ["SetAsync(CacheKey, T, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Value, p.At, t)),
            ["SetAsync(CacheKey, T, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Value, SurfaceProbe.Life, t)),
            ["SetAsync(KeyValuePair<CacheKey,T>[], CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(Values(p), t)),
            ["SetAsync(KeyValuePair<CacheKey,T>[], DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(Values(p), p.At, t)),
            ["SetAsync(KeyValuePair<CacheKey,T>[], TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(Values(p), SurfaceProbe.Life, t)),
            ["SetIfChangedAsync(CacheKey, T, IEqualityComparer<T>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => (await c.SetIfChangedAsync(p.Key, p.Value, comparer, p.At, t)).Outcome.ToString(),
            ["SetIfChangedAsync(CacheKey, T, IEqualityComparer<T>, TimeSpan, CancellationToken)"] = async (c, p, t) => (await c.SetIfChangedAsync(p.Key, p.Value, comparer, SurfaceProbe.Life, t)).Outcome.ToString(),
            ["TimeToLiveAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.OfExpiry(await c.TimeToLiveAsync(p.Key, t)),
            ["TryAddAsync(CacheKey, T, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.TryAddAsync(p.Key, p.Value, t)),
            ["TryAddAsync(CacheKey, T, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.TryAddAsync(p.Key, p.Value, p.At, t)),
            ["TryAddAsync(CacheKey, T, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.TryAddAsync(p.Key, p.Value, SurfaceProbe.Life, t)),
            ["TryFillAsync(CacheKey, T, DateTimeOffset, CancellationToken)"] = async (c, p, t) => (await c.TryFillAsync(p.Key, p.Value, p.At, t)).Outcome.ToString(),
            ["TryFillAsync(CacheKey, T, TimeSpan, CancellationToken)"] = async (c, p, t) => (await c.TryFillAsync(p.Key, p.Value, SurfaceProbe.Life, t)).Outcome.ToString(),
        };
    }

    private static KeyValuePair<CacheKey, string>[] Entries(SurfaceProbe probe) => [new(probe.Key, SurfaceProbe.State)];

    private static KeyValuePair<CacheKey, Item?>[] Values(SurfaceProbe probe) => [new(probe.Key, probe.Value)];

    private static string Many(KeyValuePair<string, Item?>[] made) => SurfaceResults.Of(made.Select(m => m.Value));
}
