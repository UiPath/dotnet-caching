namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>A local hit by span, or false whenever the string path is needed: another <see cref="IMemoryCache"/>, a strategy that declines, an empty or overlong key, a disconnected inner tier not served locally, or Trace logging, which renders the key. Cancellation is observed where <see cref="CacheEntryBuilder"/> observes it: once the key is known non-empty, before the strategy.</summary>
    private bool TryGetLocal<T>(ReadOnlySpan<char> cacheKey, CancellationToken token, [MaybeNullWhen(false)] out ICacheEntry<T> entry)
    {
        var probe = ProbeLocal<T>(cacheKey, token, out var found);
        entry = found!;
        return probe == LocalProbe.Hit;
    }

    /// <summary>A local hit by the key's text, without changing its casing.</summary>
    private bool TryGetLocal<T>(CacheKey cacheKey, CancellationToken token, [MaybeNullWhen(false)] out ICacheEntry<T> entry)
    {
        var probe = ProbeLocal<T>(cacheKey, token, out var found);
        entry = found!;
        return probe == LocalProbe.Hit;
    }

    /// <summary>The read behind <see cref="TryGetLocal{T}(ReadOnlySpan{char}, CancellationToken, out ICacheEntry{T})"/>, which also says when the tier definitively holds nothing.</summary>
    private LocalProbe ProbeLocal<T>(ReadOnlySpan<char> cacheKey, CancellationToken token, out ICacheEntry<T>? entry)
    {
        entry = default;
        if (_memoryCache is not MemoryCache memoryCache || !(_connectionState.IsConnected || _useLocalOnlyWhenDisconnected) || _logger.IsEnabled(LogLevel.Trace))
        {
            return LocalProbe.Unavailable;
        }

        Span<char> composed = stackalloc char[SpanKey.MaxLength];
        if (!SpanKey.TryCompose<T>(_entryBuilder.KeyStrategy, cacheKey, composed, out var written, token))
        {
            return LocalProbe.Unavailable;
        }

        if (!memoryCache.TryGetValue(composed[..written], out var cached))
        {
            return LocalProbe.Miss;
        }

        if (!TryLocalHit(cached, out ICacheEntry<T>? found))
        {
            return LocalProbe.Unavailable;
        }

        if (!(_connectionState.IsConnected || _useLocalOnlyWhenDisconnected))
        {
            return LocalProbe.Unavailable;
        }

        MarkRead(found);
        entry = found;
        return LocalProbe.Hit;
    }

    /// <summary>The read behind <see cref="TryGetLocal{T}(CacheKey, CancellationToken, out ICacheEntry{T})"/>, which also says when the tier definitively holds nothing.</summary>
    private LocalProbe ProbeLocal<T>(CacheKey cacheKey, CancellationToken token, out ICacheEntry<T>? entry)
    {
        // The default strategy stores the name exactly as the caller built it, in every casing mode.
        if (_entryBuilder.KeyStrategy is DefaultCacheKeyStrategy)
        {
            return ProbeLocalByName(cacheKey, out entry);
        }

        // Span composition normalizes the name again using the default casing.
        if (cacheKey.Casing != CacheKey.DefaultCasing)
        {
            entry = default;
            return LocalProbe.Unavailable;
        }

        return ProbeLocal(cacheKey.Name.AsSpan(), token, out entry);
    }

    /// <summary>The read by the key's text, which <see cref="DefaultCacheKeyStrategy"/> leaves as the tier stores it: no composing, so a miss costs one lookup and a hit allocates nothing and binds no state.</summary>
    private LocalProbe ProbeLocalByName<T>(CacheKey cacheKey, out ICacheEntry<T>? entry)
    {
        entry = default;
        if (cacheKey.IsNull || !(_connectionState.IsConnected || _useLocalOnlyWhenDisconnected) || _logger.IsEnabled(LogLevel.Trace))
        {
            return LocalProbe.Unavailable;
        }

        if (!_memoryCache.TryGetValue(cacheKey.Name, out var cached))
        {
            return LocalProbe.Miss;
        }

        if (!TryLocalHit(cached, out ICacheEntry<T>? found))
        {
            return LocalProbe.Unavailable;
        }

        MarkRead(found);
        entry = found;
        return LocalProbe.Hit;
    }

    /// <summary>Whether a value the memory tier returned may answer as a hit. The sealed entry type comes first, so an entry this cache wrote skips the interface cast helper.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryLocalHit<T>(object? cached, [NotNullWhen(true)] out ICacheEntry<T>? found)
    {
        if (cached is CacheEntryFactory.CacheEntry<T> own)
        {
            found = own;
            return true;
        }

        found = cached as ICacheEntry<T>;
        return found is not null && Live(found);
    }

    /// <summary>A local hit that <see cref="GetOrAddInternalAsync{T}"/> would return as found. Not a hit under a rehydrating policy, which needs the <see cref="CacheKey"/>, for a cancelled token, which the key path reports through its task, and for an entry that is not found, which the key path judges.</summary>
    private LocalProbe ProbeGetOrAddLocal<T>(ReadOnlySpan<char> cacheKey, CachePolicy policy, CancellationToken token, out T? value)
    {
        var probe = ProbeGetOrAddLocalEntry<T>(cacheKey, policy, token, out var entry);
        value = entry is null ? default : entry.Value;
        return probe;
    }

    /// <summary>As the overload that yields the value, but yields the entry, so a caller can report its expiration.</summary>
    private LocalProbe ProbeGetOrAddLocalEntry<T>(ReadOnlySpan<char> cacheKey, CachePolicy policy, CancellationToken token, out ICacheEntry<T>? hit)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        hit = default;
        if (token.IsCancellationRequested)
        {
            return LocalProbe.Unavailable;
        }

        var probe = ProbeLocal<T>(cacheKey, token, out var entry);
        if (probe != LocalProbe.Hit)
        {
            return probe;
        }

        if ((policy.RehydrateEnabled == true && policy.Rehydrate is not null) || !entry!.Found)
        {
            return LocalProbe.Unavailable;
        }

        hit = entry;
        return LocalProbe.Hit;
    }
}
