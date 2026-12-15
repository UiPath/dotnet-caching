namespace UiPath.Caching.Migration.Tests.Support.SurfaceRules;

/// <summary>One call of every member of <see cref="IHashCache{T}"/> that has a rule, answered as a word of <see cref="SurfaceResults"/>.</summary>
internal static class HashMemberCalls
{
    public static IReadOnlyDictionary<string, Func<IHashCache<Item>, SurfaceProbe, CancellationToken, Task<string>>> Table { get; } = Build();

    /// <summary>The members that run the caller's generator on a miss.</summary>
    public static bool RunsGenerator(string member) => member.StartsWith("GetOrAdd", StringComparison.Ordinal);

    private static Dictionary<string, Func<IHashCache<Item>, SurfaceProbe, CancellationToken, Task<string>>> Build()
    {
        var options = new HashCacheEntryOptions(TimeToLive: SurfaceProbe.Life);
        IDictionary<string, string?> metadata = new Dictionary<string, string?> { ["m"] = "x" };
        return new Dictionary<string, Func<IHashCache<Item>, SurfaceProbe, CancellationToken, Task<string>>>(StringComparer.Ordinal)
        {
            ["ContainsAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.ContainsAsync(p.Key, t)),
            ["ExpireTimeAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.OfExpiry(await c.ExpireTimeAsync(p.Key, t)),
            ["GetAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetAsync(p.Key, t)),
            ["GetAsync(CacheKey, String[], CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetAsync(p.Key, [SurfaceProbe.Field], t)),
            ["GetCacheEntryAsync(CacheKey, CancellationToken)"] = async (c, p, t) => (await c.GetCacheEntryAsync(p.Key, t)).Found ? SurfaceResults.Hit : SurfaceResults.Miss,
            ["GetItemAsync(CacheKey, String, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetItemAsync(p.Key, SurfaceProbe.Field, t)),
            ["GetMetadataAsync(CacheKey, CancellationToken)"] = async (c, p, t) => await c.GetMetadataAsync(p.Key, t) is { Count: > 0 } ? SurfaceResults.Hit : SurfaceResults.Miss,
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<IDictionary<String,T>>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.MakeHash, t)),
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<IDictionary<String,T>>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.MakeHash, p.At, t)),
            ["GetOrAddAsync(CacheKey, Func<CancellationToken,Task<IDictionary<String,T>>>, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync(p.Key, p.MakeHash, SurfaceProbe.Life, t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<IDictionary<String,T>>>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.MakeHash(token), t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<IDictionary<String,T>>>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.MakeHash(token), p.At, t)),
            ["GetOrAddAsync<TState>(CacheKey, TState, Func<TState,CancellationToken,Task<IDictionary<String,T>>>, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.GetOrAddAsync<string>(p.Key, SurfaceProbe.State, (_, token) => p.MakeHash(token), SurfaceProbe.Life, t)),
            ["Name"] = (c, _, _) => Task.FromResult(c.Name.Length > 0 ? SurfaceResults.Name : string.Empty),
            ["RefreshAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, t)),
            ["RefreshAsync(CacheKey, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, p.At, t)),
            ["RefreshAsync(CacheKey, HashCacheEntryOptions, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, options, t)),
            ["RefreshAsync(CacheKey, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RefreshAsync(p.Key, SurfaceProbe.Life, t)),
            ["RemoveAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.RemoveAsync(p.Key, t)),
            ["SetAsync(CacheKey, IDictionary<String,T>, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Fields, t)),
            ["SetAsync(CacheKey, IDictionary<String,T>, DateTimeOffset, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Fields, p.At, t)),
            ["SetAsync(CacheKey, IDictionary<String,T>, HashCacheEntryOptions, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Fields, options, t)),
            ["SetAsync(CacheKey, IDictionary<String,T>, TimeSpan, CancellationToken)"] = async (c, p, t) => SurfaceResults.Of(await c.SetAsync(p.Key, p.Fields, SurfaceProbe.Life, t)),
            ["SetMetadataAsync(CacheKey, IDictionary<String,String>, CancellationToken)"] = (c, p, t) => RefusedAsync(() => c.SetMetadataAsync(p.Key, metadata, t)),
            ["TimeToLiveAsync(CacheKey, CancellationToken)"] = async (c, p, t) => SurfaceResults.OfExpiry(await c.TimeToLiveAsync(p.Key, t)),
        };
    }

    private static async Task<string> RefusedAsync(Func<ValueTask<bool>> call)
    {
        try
        {
            return SurfaceResults.Of(await call());
        }
        catch (NotSupportedException)
        {
            return SurfaceResults.Refused;
        }
    }
}
