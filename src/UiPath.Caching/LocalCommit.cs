namespace UiPath.Caching;

/// <summary>The memory cache's own entry of a background write's first store, which the write's promotion extends in place.</summary>
internal sealed class LocalCommit
{
    public Microsoft.Extensions.Caching.Memory.ICacheEntry? Entry { get; set; }
}
