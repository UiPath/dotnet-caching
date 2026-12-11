namespace UiPath.Caching;

public interface ICacheOptions
{
    bool Enabled { get; }

    TimeSpan? DefaultExpiration { get; }

    ICacheEntryFactory? EntryFactory { get; set; }

    ICacheKeyStrategy? CacheKeyStrategy { get; set; }

    bool? ConnectionMonitorEnabled { get; set; }

    /// <summary>When true, <c>GetOrAddAsync</c> caches a generator's null or empty result instead of re-invoking the generator, and <c>SetAsync(key, null)</c> or an empty value persists the sentinel instead of removing the entry. Default false.</summary>
    bool CacheNullValues { get => false; set => _ = value; }
}
