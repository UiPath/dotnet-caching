namespace UiPath.Caching.KeyMove;

/// <summary>What <c>RemoveGroup</c> checks before it removes a done group with a set cache.</summary>
/// <param name="Caches">The caches this node registers, whose set caches must key on the new side.</param>
/// <param name="Fleet">Every advert, whose nodes must be fresh and key those set caches on the new side too; null, or a null read, checks this node alone.</param>
/// <param name="AdvertFresh">How old an advert may be and still count as fresh.</param>
/// <param name="Alert">Names the nodes that keep the group.</param>
/// <param name="OnInstances">The group's sides are two instances, where a set keys the same on both, so no layout check applies.</param>
internal sealed record SetCacheCheck(
    IReadOnlyList<KeyMoveCache> Caches,
    Func<CancellationToken, Task<IReadOnlyList<NodeAdvert>?>>? Fleet = null,
    TimeSpan AdvertFresh = default,
    Action<KeyMoveAlert>? Alert = null,
    Func<string, bool>? OnInstances = null);
