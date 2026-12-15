namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What <c>RemoveGroup</c> checks before it removes a done group with a set cache.</summary>
internal sealed record SetCacheCheck(
    IReadOnlyList<KeyMoveCache> Caches,
    Func<CancellationToken, Task<IReadOnlyList<NodeAdvert>?>>? Fleet = null,
    TimeSpan AdvertFresh = default,
    Action<KeyMoveAlert>? Alert = null,
    Func<string, bool>? OnInstances = null);
