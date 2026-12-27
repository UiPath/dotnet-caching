namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The same call over every cache of a mixed <see cref="MovingCacheHost"/>, string or hash.</summary>
internal static class MovingCacheCalls
{
    public static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    public static string[] Caches => [MovingCacheHost.CacheId, MovingCacheHost.TextsId, MovingCacheHost.RowsId, MovingCacheHost.KeptRowsId];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Copying without the mover, so nothing but a client moves a key.
    public static async Task EnterCopyingAsync(MovingCacheHost host)
    {
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        await host.AdvanceAsync("S2");
        await host.AdvanceAsync("S3");
    }

    // Writes the whole key; a hash holds the value in one field.
    public static async Task<bool> SetValueAsync(MovingCacheHost host, string cache, string key, long value)
    {
        await host.FollowServerTimeAsync();
        return HoldsHashes(cache)
            ? await host.Rows(cache).SetAsync(CacheKey.Verbatim(key), new Dictionary<string, List<long>?> { ["a"] = [value] }, new HashCacheEntryOptions(TimeToLive: Hour, SetOption: HashCacheSetOption.KeyReplace), Ct)
            : await Values(host, cache).SetAsync(CacheKey.Verbatim(key), [value], Hour, Ct);
    }

    public static async Task<long?> ReadValueAsync(MovingCacheHost host, string cache, string key)
    {
        if (!HoldsHashes(cache))
        {
            return (await Values(host, cache).GetAsync(CacheKey.Verbatim(key), Ct))?[0];
        }

        var fields = await host.Rows(cache).GetAsync(CacheKey.Verbatim(key), Ct);
        return fields.TryGetValue("a", out var value) ? value![0] : null;
    }

    public static async Task<bool> RemoveValueAsync(MovingCacheHost host, string cache, string key) => HoldsHashes(cache)
        ? await host.Rows(cache).RemoveAsync(CacheKey.Verbatim(key), Ct)
        : await Values(host, cache).RemoveAsync(CacheKey.Verbatim(key), Ct);

    private static bool HoldsHashes(string cache) => cache is MovingCacheHost.RowsId or MovingCacheHost.KeptRowsId;

    private static ICache<List<long>> Values(MovingCacheHost host, string cache) => cache == MovingCacheHost.TextsId ? host.Texts : host.Cache;
}
