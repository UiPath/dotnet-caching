namespace UiPath.Caching;

/// <summary>A tier that lists the key names of one cache, told apart by the text the cache key strategy puts before every key name.</summary>
internal interface IPrefixScanTier
{
    /// <summary>Pages of verbatim key names, at most 500 each; a name can come back more than once.</summary>
    IAsyncEnumerable<CacheKey[]> ScanNamesAsync(string namePrefix, CancellationToken token);
}
