namespace UiPath.Caching;

/// <summary>A shared (distributed) inner tier, Redis or any other cache, with the capabilities it implements.</summary>
internal sealed class SharedInnerTier(object cache, InMemoryRedisCacheOptions? options = null) : InnerTier(true, cache as ISharedTier, VersionedFor(cache, options), LimitsFor(options), cache as IConnectionState, FrameTiers.KeepsBounds(cache), cache is IStaleCopyTier { GivesStaleCopies: true })
{
    private readonly object _cache = cache;

    public override bool MayHaveMetWindowedFrame => FrameTiers.MayHaveMet(_cache);

    private static ISharedHashTier? VersionedFor(object cache, InMemoryRedisCacheOptions? options) =>
        options is { PeerFieldUpdates: true } ? cache as ISharedHashTier : null;

    private static PeerFieldLimits LimitsFor(InMemoryRedisCacheOptions? options) =>
        options is null ? default : new PeerFieldLimits(Math.Max(1, options.PeerFieldUpdateMaxFields), Math.Max(1, options.PeerFieldUpdateMaxBytes));
}
