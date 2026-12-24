namespace UiPath.Caching;

/// <summary>A tier that clears the keys of one cache, told apart by the text the cache key strategy puts before every key name.</summary>
internal interface IPrefixClearCache
{
    ValueTask ClearAsync<T>(string namePrefix, CancellationToken token);
}
