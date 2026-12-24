namespace UiPath.Caching.Broadcast;

/// <summary>The key and logging identity shared by an entry and its change token.</summary>
internal interface ITokenIdentity
{
    string Key { get; }

    Type? EntryType { get; }

    CacheKey CallerKey { get; }
}
