using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IResultCache
{
    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default)
        => GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(generator), PolicyDuration(policy), policy, token);

    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        => GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(generator), CallerDuration(expiration), policy, token);

    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        => EntryMetadataEnabled
            ? GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(generator), CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(generator), CallerDuration(expiration), policy, token);

    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default)
        => GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(state, generator), PolicyDuration(policy), policy, token);

    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        => GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(state, generator), CallerDuration(expiration), policy, token);

    public ValueTask<CacheResult<T>> GetOrAddResultAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        => EntryMetadataEnabled
            ? GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(state, generator), CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddResultCoreAsync(cacheKey, GeneratorRecorder<T>.For(state, generator), CallerDuration(expiration), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token)
        where T : default
        => GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(generator), PolicyDuration(policy), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token)
        where T : default
        => GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(generator), CallerDuration(expiration), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
        where T : default
        => EntryMetadataEnabled
            ? GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(generator), CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(generator), CallerDuration(expiration), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token)
        where T : default
        => GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(state, generator), PolicyDuration(policy), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token)
        where T : default
        => GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(state, generator), CallerDuration(expiration), policy, token);

    ValueTask<CacheResult<T>> IResultCache.GetOrAddResultAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
        where T : default
        => EntryMetadataEnabled
            ? GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(state, generator), CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddResultCoreAsync(new CacheKey(cacheKey), GeneratorRecorder<T>.For(state, generator), CallerDuration(expiration), policy, token);

    private async ValueTask<CacheResult<T>> AttributeAsync<T>(ValueTask<T?> shared, IInFlightRun run, GeneratorRecorder<T> recorder, CacheKey cacheKey, CancellationToken token)
    {
        var value = await shared.ConfigureAwait(false);
        var expiration = run.ExpirationUnread ? await ReadDeadlineAsync<T>(cacheKey, token).ConfigureAwait(false) : run.Expiration;
        return new CacheResult<T>(value, expiration, recorder.Ran);
    }

    /// <summary>As <see cref="AttributeAsync{T}"/>, on a node that reads entry frames: the deadline is read by <see cref="ReadDeadlineByFrameAsync{T}"/>, and never belongs to another value than the joined one.</summary>
    private async ValueTask<CacheResult<T>> AttributeByFrameAsync<T>(ValueTask<T?> shared, IInFlightRun run, GeneratorRecorder<T> recorder, CacheKey cacheKey, CancellationToken token)
    {
        var value = await shared.ConfigureAwait(false);
        var expiration = run.ExpirationUnread ? await ReadDeadlineByFrameAsync<T>(cacheKey, token).ConfigureAwait(false) : run.Expiration;
        return new CacheResult<T>(value, expiration, recorder.Ran);
    }

    private ValueTask<CacheResult<T>> AttributedAsync<T>(ValueTask<T?> shared, IInFlightRun run, GeneratorRecorder<T> recorder, CacheKey cacheKey, CancellationToken token) =>
        EntryMetadataEnabled ? AttributeByFrameAsync(shared, run, recorder, cacheKey, token) : AttributeAsync(shared, run, recorder, cacheKey, token);

    /// <summary>The result of a call that joined a run: what is reported is the run its value came from, which is another one when the first ended cancelled.</summary>
    private async ValueTask<CacheResult<T>> AttributeJoinedAsync<T>(ValueTask<(T? Value, IInFlightRun Run)> joined, GeneratorRecorder<T> recorder, CacheKey cacheKey, CancellationToken token)
    {
        var (value, run) = await joined.ConfigureAwait(false);
        return await AttributedAsync(new ValueTask<T?>(value), run, recorder, cacheKey, token).ConfigureAwait(false);
    }

    /// <summary>The deadline of a hit that a plain call's read found without its TTL: one PTTL, only for a result call that joined that read. A separate command after the shared GET: if the key is rewritten in between, the deadline is the new value's; if it is deleted, null.</summary>
    private async ValueTask<DateTimeOffset?> ReadDeadlineAsync<T>(CacheKey cacheKey, CancellationToken token)
    {
        var left = await KeyTimeToLiveAsync(_read, StartOperation<T>(nameof(GetOrAddResultAsync)), _redisKeyStrategy, cacheKey, _logFailure, token).ConfigureAwait(false);
        return left is { } lifetime ? StoredDeadline(lifetime) : null;
    }

    private ValueTask<CacheResult<T>> GetOrAddResultCoreAsync<T>(CacheKey cacheKey, GeneratorRecorder<T> recorder, TimeSpan duration, CachePolicy? policy, CancellationToken token, DateTimeOffset? until = null, WriteAnchor anchor = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            frame = frame with { Until = until, Anchor = anchor };
            return format.IsDefault
                ? GetOrAddResultCoreAsync(cacheKey, recorder, duration, policy, new FramedFormat<PlainFormat>(default, frame), token)
                : GetOrAddResultCoreAsync(cacheKey, recorder, duration, policy, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? GetOrAddResultCoreAsync(cacheKey, recorder, duration, policy, default(PlainFormat), token)
            : GetOrAddResultCoreAsync(cacheKey, recorder, duration, policy, format, token);
    }

    private ValueTask<CacheResult<T>> GetOrAddResultCoreAsync<T, TFormat>(CacheKey cacheKey, GeneratorRecorder<T> recorder, TimeSpan duration, CachePolicy? policy, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var redisKey = ToRedisKey(cacheKey, token);
        var generations = GenerationsOf<T>();
        var key = new HashedRedisKey(redisKey);
        var args = (this, cacheKey, redisKey, recorder, (policy ?? DefaultPolicy)?.FactoryTimeout, duration, format);
        Func<(RedisCache Cache, CacheKey Key, RedisKey RedisKey, GeneratorRecorder<T> Recorder, TimeSpan? FactoryTimeout, TimeSpan Duration, TFormat Format), IInFlightEnd<T?>, ValueTask<T?>> work =
            static (args, run) => args.Cache.ReadOrGenerateResultAsync(args.Key, args.RedisKey, args.Recorder, args.FactoryTimeout, args.Duration, args.Format, run);
        var shared = generations.StartOrJoinAsync(key, args, work, token, out var started, out var flight);
        var call = started
            ? AttributedAsync(shared, flight, recorder, cacheKey, token)
            : AttributeJoinedAsync(generations.WaitOrRetryAsync(shared, flight, key, args, work, token), recorder, cacheKey, token);
        var resolved = policy ?? DefaultPolicy;
        return WantsFailureFallback(resolved) ? OrStaleResultAsync(call, redisKey, format, resolved, token) : call;
    }

    /// <summary>The lifetime a write kept, as the deadline to report; none for an entry without expiry.</summary>
    private DateTimeOffset? StoredDeadline(TimeSpan lifetime)
    {
        var deadline = Clock.ToDateTimeOffset(lifetime);
        return deadline == DateTimeOffset.MaxValue ? null : deadline;
    }

    /// <summary>The work of the result run, which ends the run itself (see <see cref="IInFlightEnd{TResult}"/>) once the expiration to report is recorded on it.</summary>
    private async ValueTask<T?> ReadOrGenerateResultAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, GeneratorRecorder<T> recorder, TimeSpan? factoryTimeout, TimeSpan duration, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        T? ret;
        try
        {
            var token = run.Token;

            // One read of value and expiration together, shared by every caller of the key.
            var entry = await GetCacheEntryInternalAsync<T, TFormat>(cacheKey, format, token, nameof(GetOrAddResultAsync)).ConfigureAwait(false);
            if (entry.Found)
            {
                run.Expiration = entry.Expiration == DateTimeOffset.MaxValue ? null : entry.Expiration;
                ret = entry.Value;
            }
            else
            {
                LogCacheMissed(Logged(cacheKey, redisKey, typeof(T)));
                ret = await GenerateOrFillAsync(cacheKey, redisKey, recorder.Generator, static (g, ct) => g(ct), factoryTimeout, duration, format, run, token).ConfigureAwait(false);
                // Only a value that was written has an expiration to report.
                if (ShouldStoreGenerated(ret)
                    && await StoreGeneratedForFormatAsync(cacheKey, redisKey, ret, duration, format, run, token).ConfigureAwait(false)
                    && NeverFramed<TFormat>())
                {
                    run.Expiration = StoredDeadline(duration);
                }
            }
        }
        catch (Exception ex)
        {
            run.Fail(ex);
            throw;
        }

        run.Complete(ret);
        return ret;
    }
}
