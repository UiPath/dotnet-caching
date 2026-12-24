using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    private interface IReadTelemetry
    {
        static abstract bool DeferTelemetry { get; }
    }

    private interface IReadShape<in T, out TResult> : IReadTelemetry
    {
        static abstract TResult Of(ICacheEntry<T?> entry, bool fromRead, bool expired, RedisKey key, in TelemetryScope operation);
    }

    /// <summary>The entry read that runs for one format.</summary>
    private interface IEntryReader
    {
        static abstract ValueTask<ICacheEntry<T?>> ReadAsync<T, TFormat>(RedisCache cache, CacheKey cacheKey, TFormat format, bool probeMiss, CancellationToken token)
            where TFormat : struct, IValueFormat;
    }

    private ValueTask<EntryBeforeConfirmation<T>> GetCacheEntryBeforeConfirmationAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        format.Frame.Window > TimeSpan.Zero
            ? GetCacheEntryAnchoredAsync<T, TFormat, EntryBeforeConfirmationShape<T>, EntryBeforeConfirmation<T>>(cacheKey, format, nameof(GetCacheEntryInternalAsync), token)
            : GetCacheEntryReadAsync<T, TFormat, EntryBeforeConfirmationShape<T>, EntryBeforeConfirmation<T>>(cacheKey, format, nameof(GetCacheEntryInternalAsync), token);

    /// <summary>The entry read under the policy's format, with or without the confirm read of <typeparamref name="TReader"/>.</summary>
    private ValueTask<ICacheEntry<T?>> ReadEntryAsync<T, TReader>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
        where TReader : struct, IEntryReader
    {
        var format = FormatFor(policy, forWrite: false);
        var probeMiss = (policy?.ProbeEntryMisses ?? DefaultPolicy.ProbeEntryMisses) == true;
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff ? TReader.ReadAsync<T, FramedFormat<ValueFormat>>(this, cacheKey, new(format, frame), probeMiss, token) : TReader.ReadAsync<T, FramedFormat<PlainFormat>>(this, cacheKey, new(default, frame), probeMiss, token);
        }

        return format.Sniff ? TReader.ReadAsync<T, ValueFormat>(this, cacheKey, format, probeMiss, token) : TReader.ReadAsync<T, PlainFormat>(this, cacheKey, default, probeMiss, token);
    }

    private readonly struct PlainEntryReader : IEntryReader
    {
        public static ValueTask<ICacheEntry<T?>> ReadAsync<T, TFormat>(RedisCache cache, CacheKey cacheKey, TFormat format, bool probeMiss, CancellationToken token)
            where TFormat : struct, IValueFormat => cache.GetCacheEntryInternalAsync<T, TFormat>(cacheKey, format, token, probeMiss: probeMiss);
    }

    private readonly struct StaleCopyEntryReader : IEntryReader
    {
        public static ValueTask<ICacheEntry<T?>> ReadAsync<T, TFormat>(RedisCache cache, CacheKey cacheKey, TFormat format, bool probeMiss, CancellationToken token)
            where TFormat : struct, IValueFormat => cache.GetCacheEntryOrStaleAsync<T, TFormat>(cacheKey, format, readOnly: false, token);
    }

    /// <summary>The entry read of a plain read that may return the confirmed expired copy: its confirm read writes nothing.</summary>
    private readonly struct StaleReadEntryReader : IEntryReader
    {
        public static ValueTask<ICacheEntry<T?>> ReadAsync<T, TFormat>(RedisCache cache, CacheKey cacheKey, TFormat format, bool probeMiss, CancellationToken token)
            where TFormat : struct, IValueFormat => cache.GetCacheEntryOrStaleAsync<T, TFormat>(cacheKey, format, readOnly: true, token);
    }

    private readonly struct EntryShape<T> : IReadShape<T, ICacheEntry<T?>>
    {
        public static bool DeferTelemetry => false;

        public static ICacheEntry<T?> Of(ICacheEntry<T?> entry, bool fromRead, bool expired, RedisKey key, in TelemetryScope operation) => entry;
    }

    private readonly struct EntryBeforeConfirmationShape<T> : IReadShape<T, EntryBeforeConfirmation<T>>
    {
        public static bool DeferTelemetry => true;

        public static EntryBeforeConfirmation<T> Of(ICacheEntry<T?> entry, bool fromRead, bool expired, RedisKey key, in TelemetryScope operation) =>
            new(entry, fromRead, expired, key, operation);
    }

    /// <summary>The entry read whose report is left to its caller. <paramref name="FromRead"/> is false for the miss entry made after the read, so the caller reports a miss whatever that entry says.</summary>
    private readonly record struct EntryBeforeConfirmation<T>(ICacheEntry<T?> Entry, bool FromRead, bool Expired, RedisKey Key, TelemetryScope Operation);
}
