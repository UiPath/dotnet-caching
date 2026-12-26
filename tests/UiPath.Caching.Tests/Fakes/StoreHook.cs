namespace UiPath.Caching.Tests.Fakes;

/// <summary>Runs a step inside a store of a local tier that has no hooks of its own: the cache asks for the size of an entry once it listens for it and before it commits it.</summary>
internal sealed class StoreHook : ICacheEntrySizeProvider
{
    /// <summary>Runs on the storing thread, before each commit.</summary>
    public Action? BeforeCommit { get; set; }

    public InMemoryRedisCacheOptions Options => new() { SizeLimit = 1_000_000, SizeProvider = this };

    public long GetSize(ICacheEntry entry)
    {
        BeforeCommit?.Invoke();
        return 1;
    }
}
