using System.Buffers.Text;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Caching.Distributed;
using UiPath.Caching.Config;

namespace UiPath.Caching.Distributed;

/// <summary><see cref="IDistributedCache"/> over an <see cref="IHashCache"/>. Keys are case-sensitive; each entry is a hash of <c>data</c> plus <c>absexp</c>/<c>sldexp</c> metadata, so a refresh reads the metadata without the payload. The caller's key is trimmed before the key strategy sees it, so a <see cref="CacheKeyCasing.Verbatim"/> strategy cannot restore the whitespace.</summary>
internal sealed partial class UiPathDistributedCache : IDistributedCache
{
    private const string DataField = "data";
    private const string AbsoluteExpirationField = "absexp";
    private const string SlidingExpirationField = "sldexp";
    private const long Absent = -1;

    private static readonly string[] MetadataFields = [AbsoluteExpirationField, SlidingExpirationField];
    private static readonly string[] EntryFields = [DataField, AbsoluteExpirationField, SlidingExpirationField];

    private static readonly ReadOnlyMemory<byte> AbsentTicks = "-1"u8.ToArray();

    private readonly IHashCache _cache;
    private readonly ICacheKeyStrategy _keyStrategy;
    private readonly CachePolicy? _policy;
    private readonly TimeSpan? _defaultEntryExpiration;
    private readonly bool _allowUnboundedEntries;
    private readonly bool _slideByRewrite;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;

    public UiPathDistributedCache(
        IHashCache cache,
        UiPathDistributedCacheOptions options,
        ICacheKeyStrategy keyStrategy,
        CachePolicy? policy,
        ILogger logger,
        TimeProvider clock,
        bool slideByRewrite = false,
        bool tierRetainsValues = false)
    {
        ArgumentNullException.ThrowIfNull(keyStrategy);
        _cache = cache;
        _keyStrategy = keyStrategy;
        _defaultEntryExpiration = options.DefaultEntryExpiration;
        _allowUnboundedEntries = options.AllowUnboundedEntries;
        // Its writes borrow the caller's memory, so none may outlive the call: the hash cache is told no background writes whatever the policy says.
        // The values are the caller's own bytes, so they are stored as they are and never behind a value serializer's format header.
        _policy = policy is null ? null : CachePolicyMerger.Merge(AdapterPolicyFactory.Overlay, policy);
        _slideByRewrite = slideByRewrite;
        TierRetainsValues = tierRetainsValues;
        _logger = logger;
        ArgumentNullException.ThrowIfNull(clock);
        _clock = clock;
    }

    internal bool TierRetainsValues { get; }

    internal CachePolicy? Policy => _policy;

    public byte[]? Get(string key) =>
        GetAsync(key).GetAwaiter().GetResult();

    public Task<byte[]?> GetAsync(string key, CancellationToken token = default) =>
        ReadPayloadAsync(key, token).AsTask();

    public void Refresh(string key) =>
        RefreshAsync(key).GetAwaiter().GetResult();

    public async Task RefreshAsync(string key, CancellationToken token = default) =>
        _ = await ReadAsync(key, includeData: false, token).ConfigureAwait(false);

    public void Remove(string key) =>
        RemoveAsync(key).GetAwaiter().GetResult();

    public async Task RemoveAsync(string key, CancellationToken token = default)
    {
        var cacheKey = Encode(key);
        if (!await _cache.RemoveAsync<ReadOnlyMemory<byte>>(cacheKey, token).ConfigureAwait(false))
        {
            LogRemoveNotApplied(LoggedKey.Secret(key));
        }
    }

    public void Set(string key, byte[] value, DistributedCacheEntryOptions options) =>
        SetAsync(key, value, options).GetAwaiter().GetResult();

    public Task SetAsync(string key, byte[] value, DistributedCacheEntryOptions options, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(value);
        return WriteAsync(key, value, options, token).AsTask();
    }

    /// <summary>Past its absolute deadline: reported as a miss and left to expire, since deleting it would race a writer that has just replaced the value.</summary>
    private static bool IsExpired(DateTimeOffset? absolute, DateTimeOffset now) =>
        absolute is { } cap && cap <= now;

    /// <summary>The stored payload. Metadata without a data field is a hit with an empty payload, because the hash layer reports a zero-length value as absent.</summary>
    private static ReadOnlyMemory<byte> Payload(IDictionary<string, ReadOnlyMemory<byte>> fields) =>
        fields.TryGetValue(DataField, out var data) ? data : default;

    private static byte[] AsArray(ReadOnlyMemory<byte> payload) =>
        MemoryMarshal.TryGetArray(payload, out var segment)
            && segment.Array is { } array
            && segment.Offset == 0
            && segment.Count == array.Length
            ? array
            : payload.ToArray();

    /// <summary>Decodes both expiration fields, or reports a miss. It accepts exactly what a write can produce, and settles presence and meaning in one pass: deciding them separately let a value pass the presence test and decode to no expiration, serving an entry that never expires.</summary>
    private static bool TryDecodeMetadata(IDictionary<string, ReadOnlyMemory<byte>> fields, out EntryMetadata metadata)
    {
        metadata = default;
        if (!TryDecodeTicks(fields, AbsoluteExpirationField, DateTime.MaxValue.Ticks, out var absoluteTicks)
            || !TryDecodeTicks(fields, SlidingExpirationField, TimeSpan.MaxValue.Ticks, out var slidingTicks))
        {
            return false;
        }

        metadata = new EntryMetadata(
            absoluteTicks is { } deadline ? new DateTimeOffset(deadline, TimeSpan.Zero) : null,
            slidingTicks is { } window ? new TimeSpan(window) : null);
        return true;
    }

    /// <summary>One field: true with a value, true with null for the <see cref="Absent"/> sentinel, false for what no write could have produced (the sentinel or a strictly positive tick count within range). Parsed from the bytes, tolerating only a leading sign, as <see cref="EncodeTicks"/> emits.</summary>
    private static bool TryDecodeTicks(IDictionary<string, ReadOnlyMemory<byte>> fields, string field, long maxTicks, out long? ticks)
    {
        ticks = null;
        if (!fields.TryGetValue(field, out var raw)
            || raw.IsEmpty
            || !Utf8Parser.TryParse(raw.Span, out long value, out var consumed)
            || consumed != raw.Length)
        {
            return false;
        }

        if (value == Absent)
        {
            return true;
        }

        if (value < 1 || value > maxTicks)
        {
            return false;
        }

        ticks = value;
        return true;
    }

    private static ReadOnlyMemory<byte> EncodeTicks(long? ticks)
    {
        if (ticks is not { } value)
        {
            return AbsentTicks;
        }

        Span<byte> digits = stackalloc byte[20];   // long.MinValue is 20 characters
        Utf8Formatter.TryFormat(value, digits, out var written);
        return digits[..written].ToArray();
    }

    private static DateTimeOffset AddClamped(DateTimeOffset now, long ticks)
    {
        var remaining = DateTimeOffset.MaxValue.UtcTicks - now.UtcTicks;
        return ticks >= remaining ? DateTimeOffset.MaxValue : now.AddTicks(ticks);
    }

    private static TimeSpan? ResolveTimeToLive(DateTimeOffset now, TimeSpan? sliding, DateTimeOffset? absolute)
    {
        var remaining = absolute is { } cap ? cap - now : (TimeSpan?)null;
        return (sliding, remaining) switch
        {
            ({ } window, { } left) => TimeSpan.FromTicks(Math.Min(window.Ticks, left.Ticks)),
            ({ } window, null) => window,
            (null, { } left) => left,
            _ => null,
        };
    }

    private static DateTimeOffset? ResolveAbsoluteExpiration(DateTimeOffset now, DistributedCacheEntryOptions options)
    {
        if (options.AbsoluteExpiration is { } absolute)
        {
            return absolute <= now
                ? throw new ArgumentOutOfRangeException(nameof(options), absolute, "The absolute expiration must be in the future.")
                : absolute;
        }

        return options.AbsoluteExpirationRelativeToNow is { } relative ? AddClamped(now, relative.Ticks) : null;
    }

    private async ValueTask<byte[]?> ReadPayloadAsync(string key, CancellationToken token) =>
        await ReadAsync(key, includeData: true, token).ConfigureAwait(false) is { } fields ? AsArray(Payload(fields)) : null;

    private async ValueTask WriteAsync(string key, ReadOnlyMemory<byte> value, DistributedCacheEntryOptions options, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(options);

        var cacheKey = Encode(key);
        var now = _clock.GetUtcNow();
        var absolute = ResolveAbsoluteExpiration(now, options);
        var sliding = options.SlidingExpiration;
        var fields = new Dictionary<string, ReadOnlyMemory<byte>>(3, StringComparer.Ordinal)
        {
            [DataField] = value,
            [AbsoluteExpirationField] = EncodeTicks(absolute?.UtcTicks),
            [SlidingExpirationField] = EncodeTicks(sliding?.Ticks),
        };

        var ttl = ResolveTimeToLive(now, sliding, absolute);
        if (!await StoreAsync(cacheKey, fields, ttl, token).ConfigureAwait(false))
        {
            LogWriteNotApplied(LoggedKey.Secret(key));
        }
    }

    /// <summary>Writes the entry, honoring "until removed" literally: <see cref="DateTimeOffset.MaxValue"/> persists the key. Tested before the configured default so that default cannot override the flag.</summary>
    private ValueTask<bool> StoreAsync(
        CacheKey cacheKey,
        IDictionary<string, ReadOnlyMemory<byte>> fields,
        TimeSpan? ttl,
        CancellationToken token)
    {
        if (ttl is null && _allowUnboundedEntries)
        {
            return _cache.SetAsync(cacheKey, fields, DateTimeOffset.MaxValue, _policy, token);
        }

        // Caller TTL, else this adapter's configured default. With neither, the provider's own
        // default applies — which is what the overload carrying no expiration asks for.
        return (ttl ?? _defaultEntryExpiration) is { } duration
            ? _cache.SetAsync(cacheKey, fields, duration, _policy, token)
            : _cache.SetAsync(cacheKey, fields, _policy, token);
    }

    /// <summary>Composes the storage key by running the configured strategy over the validated caller key.</summary>
    private CacheKey Encode(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (string.IsNullOrWhiteSpace(key))
        {
            throw new ArgumentException("The cache key must contain at least one non-whitespace character.", nameof(key));
        }

        var cacheKey = new CacheKey(key, CacheKeyCasing.Sensitive);
        var composed = _keyStrategy.GetCacheKey<ReadOnlyMemory<byte>>(cacheKey);
        if (composed.IsNull)
        {
            throw new InvalidOperationException(
                $"The cache key strategy configured on {nameof(UiPathDistributedCacheOptions)}.{nameof(UiPathDistributedCacheOptions.CacheKeyStrategy)} returned an empty key.");
        }

        if (composed.Casing is not (CacheKeyCasing.Sensitive or CacheKeyCasing.Verbatim))
        {
            throw new InvalidOperationException(
                $"The cache key strategy configured on {nameof(UiPathDistributedCacheOptions)}.{nameof(UiPathDistributedCacheOptions.CacheKeyStrategy)} returned a {composed.Casing} key, which lowercases the caller's key. {nameof(IDistributedCache)} keys are case-significant; build the result with {nameof(CacheKey)}.{nameof(CacheKey.WithName)} so the mode carries over.");
        }

        return composed;
    }

    private async ValueTask<IDictionary<string, ReadOnlyMemory<byte>>?> ReadAsync(string key, bool includeData, CancellationToken token)
    {
        var cacheKey = Encode(key);
        var fields = await _cache
            .GetAsync<ReadOnlyMemory<byte>>(cacheKey, FieldsToRead(includeData), _policy, token)
            .ConfigureAwait(false);
        if (fields is null || !TryDecodeMetadata(fields, out var metadata))
        {
            return null;
        }

        var now = _clock.GetUtcNow();
        if (IsExpired(metadata.AbsoluteExpiration, now))
        {
            return null;
        }

        if (metadata.SlidingExpiration is { } window)
        {
            var target = AddClamped(now, window.Ticks);
            if (metadata.AbsoluteExpiration is { } cap && cap < target)
            {
                target = cap;
            }

            await SlideAsync(cacheKey, fields, target, token).ConfigureAwait(false);
        }

        return fields;
    }

    /// <summary>Slide-by-rewrite writes the entry back, so it needs the payload even on a refresh; that tier's read is in-process, so pulling every field is free.</summary>
    private string[] FieldsToRead(bool includeData) =>
        includeData || _slideByRewrite ? EntryFields : MetadataFields;

    /// <summary>Extends the entry's deadline. Memory-backed tiers write it back, because their refresh evicts the local entry and the inner cache cannot restore it.</summary>
    private async ValueTask SlideAsync(
        CacheKey cacheKey,
        IDictionary<string, ReadOnlyMemory<byte>> fields,
        DateTimeOffset target,
        CancellationToken token)
    {
        if (_slideByRewrite)
        {
            _ = await _cache.SetAsync(cacheKey, fields, new HashCacheEntryOptions(target), _policy, token).ConfigureAwait(false);
            return;
        }

        _ = await _cache.RefreshAsync<ReadOnlyMemory<byte>>(cacheKey, target, _policy, token).ConfigureAwait(false);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Distributed cache write for key {Key} was not applied by the backing cache.")]
    private partial void LogWriteNotApplied(LoggedKey key);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Distributed cache remove for key {Key} reported no change.")]
    private partial void LogRemoveNotApplied(LoggedKey key);

    /// <summary>Expiration metadata as written, decoded once. Null means the sentinel: that deadline was not set.</summary>
    private readonly record struct EntryMetadata(DateTimeOffset? AbsoluteExpiration, TimeSpan? SlidingExpiration);
}
