namespace UiPath.Caching;

/// <summary>A tier that can return an expired copy with a miss.</summary>
internal interface IStaleCopyTier
{
    bool GivesStaleCopies { get; }

    /// <summary>The entry read of a caller that can adopt the copy: a miss carries it as an <see cref="IStaleMiss"/> when the policy asks for it. It never answers an expired value as found, whatever <see cref="CachePolicy.FailSafeAllowStaleReads"/> says.</summary>
    ValueTask<ICacheEntry<T?>> GetCacheEntryOrStaleAsync<T>(CacheKey cacheKey, CachePolicy policy, CancellationToken token);

    /// <summary>Removes the key's expired copy, so no fallback adopts it again, only while the key still holds that copy: a value stored since stays. A failure, which includes a read or a removal the tier gave up while it is down, is thrown, so the caller can note the key; a cancellation of the token is thrown too.</summary>
    ValueTask DropStaleCopyAsync<T>(CacheKey cacheKey, CancellationToken token);
}
