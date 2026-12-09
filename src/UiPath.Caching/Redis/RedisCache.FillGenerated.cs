using System.Runtime.CompilerServices;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The values a generator made, stored as fills that know how long the generator ran, so that a removal that landed while it ran is not undone; only with a remove tombstone.</summary>
internal sealed partial class RedisCache
{
    private static void SetGeneratedFillExpiration<T>(IInFlightEnd<T?> run, DateTimeOffset deadline) =>
        run.Expiration = deadline == DateTimeOffset.MaxValue ? null : deadline;

    private async Task<T?> GenerateAndFillAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan? factoryTimeout, TimeSpan lifetime, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        var started = Clock.GetTimestamp();
        var value = await RunGeneratorAsync(cacheKey, state, generator, factoryTimeout, run.Token).ConfigureAwait(false);
        if (IsDefault(value) && !_cacheNullValues)
        {
            return value;
        }

        // After the generator: today's reading on the unframed branch; a caller's instant first on the framed one, and a duration made an instant only when none was given.
        var (deadline, anchor) = NeverFramed<TFormat>() ? (Clock.ToDateTimeOffset(lifetime), default(WriteAnchor)) : FramedDeadline(lifetime, format);
        return await FillGeneratedAsync(cacheKey, redisKey, value, deadline, anchor, started, format, run).ConfigureAwait(false);
    }

    private async Task<GeneratedValue<T>> GenerateAndFillExpiringAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        var started = Clock.GetTimestamp();
        var generated = await RunGeneratorAsync(cacheKey, state, generator, (policy ?? DefaultPolicy)?.FactoryTimeout, run.Token).ConfigureAwait(false);
        if (generated.Storage != GeneratedStorage.Both)
        {
            // No local tier here: a value that asks for less than both tiers is kept nowhere.
            return generated;
        }

        if (!NeverFramed<TFormat>())
        {
            // A value that skips fail-safe keeps no window where it is first stored.
            return await (generated.SkipFailSafe
                ? FillExpiringFramedAsync(cacheKey, redisKey, generated, policy, new WindowlessFormat<TFormat>(format), started, run)
                : FillExpiringFramedAsync(cacheKey, redisKey, generated, policy, format, started, run)).ConfigureAwait(false);
        }

        var duration = generated.Expiration is { } expiration ? Remaining(expiration) : PolicyDuration(policy);
        if (duration is not { } lifetime || (IsDefault(generated.Value) && !_cacheNullValues))
        {
            return generated;
        }

        return generated with { Value = await FillGeneratedAsync(cacheKey, redisKey, generated.Value, Clock.ToDateTimeOffset(lifetime), default, started, format, run).ConfigureAwait(false) };
    }

    /// <summary>The framed fenced fill of a generator that names its expiration: its instant validated with its anchor in place of <see cref="Remaining"/>, or the policy duration made an instant once.</summary>
    private async Task<GeneratedValue<T>> FillExpiringFramedAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, GeneratedValue<T> generated, CachePolicy? policy, TFormat format, long started, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        if (!GeneratedUntil(generated, policy, out var until, out var anchor) || (IsDefault(generated.Value) && !_cacheNullValues))
        {
            return generated;
        }

        return generated with { Value = await FillGeneratedAsync(cacheKey, redisKey, generated.Value, until, anchor, started, format, run).ConfigureAwait(false) };
    }

    /// <summary>The instant of a framed store and its anchor: the caller's, which rides in the format, or a capture of <paramref name="lifetime"/>.</summary>
    private (DateTimeOffset Until, WriteAnchor Anchor) FramedDeadline<TFormat>(TimeSpan lifetime, TFormat format)
        where TFormat : struct, IValueFormat
    {
        if (format.Frame.Until is { } until)
        {
            return (until, format.Frame.Anchor);
        }

        var anchor = WriteAnchor.Capture(Clock, lifetime, out var deadline);
        return (deadline, anchor);
    }

    /// <summary>The value to answer: the key's own when one was stored meanwhile, the generator's otherwise. <paramref name="deadline"/> is the fill's, the repair's, every send's and the reported one; on the framed branch every attempt evaluates <paramref name="anchor"/>.</summary>
    private async Task<T?> FillGeneratedAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset deadline, WriteAnchor anchor, long startedAt, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        for (var attempt = 0; attempt < FillAttempts; attempt++)
        {
            var fence = NewFence(Clock.GetElapsedTime(startedAt));
            var filled = NeverFramed<TFormat>()
                ? await FillInternalAsync(cacheKey, redisKey, value, new PlainWriteDeadline(deadline), format, fence, run.Token).ConfigureAwait(false)
                : await FillInternalAsync(cacheKey, redisKey, value, new AnchoredWriteDeadline(deadline, anchor), format, fence, run.Token).ConfigureAwait(false);
            switch (filled.Outcome)
            {
                case FillOutcome.Added:
                    SetGeneratedFillExpiration(run, deadline);
                    return value;
                case FillOutcome.Existed:
                    run.Expiration = filled.Expiration == DateTimeOffset.MaxValue ? null : filled.Expiration;
                    run.ExpirationUnread = filled.Expiration is null;
                    return filled.Existing;
                case FillOutcome.Unreadable:
                    var replaced = NeverFramed<TFormat>()
                        ? await ReplaceUnreadableAsync(cacheKey, redisKey, value, new PlainWriteDeadline(deadline), format, run.Token, Clock.GetElapsedTime(startedAt)).ConfigureAwait(false)
                        : await ReplaceUnreadableAsync(cacheKey, redisKey, value, new AnchoredWriteDeadline(deadline, anchor), format, run.Token, Clock.GetElapsedTime(startedAt)).ConfigureAwait(false);
                    switch (replaced)
                    {
                        case UnreadableReplace.Stored:
                            SetGeneratedFillExpiration(run, deadline);
                            return value;
                        case UnreadableReplace.Changed:
                            continue;
                        default:
                            return value;
                    }

                default:
                    return value;
            }
        }

        return value;
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddFencedBatchAsync<T, TState, TArg>(
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        StoreLifetime lifetime,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        var started = new StrongBox<long>();
        return BatchGetOrAdd.RunAsync(
            this,
            entries,
            argument,
            (arg, states, ct) =>
            {
                started.Value = Clock.GetTimestamp();
                return generator(arg, states, ct);
            },
            (pairs, ct) => FillGeneratedBatchAsync(pairs, lifetime, policy, started.Value, ct),
            _cacheNullValues,
            policy,
            token);
    }

    private ValueTask<bool> FillGeneratedBatchAsync<T>(KeyValuePair<CacheKey, T?>[] pairs, StoreLifetime lifetime, CachePolicy? policy, long startedAt, CancellationToken token)
    {
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            // The instant of an At is the caller's own, with the anchor taken where the lifetime was built; a duration is captured here.
            var (until, anchor) = lifetime.Until(this, policy);
            frame = frame with { Anchor = anchor };
            return format.IsDefault
                ? FillGeneratedBatchAsync(pairs, until, startedAt, new FramedFormat<PlainFormat>(default, frame), token)
                : FillGeneratedBatchAsync(pairs, until, startedAt, new FramedFormat<ValueFormat>(format, frame), token);
        }

        var deadline = Clock.ToDateTimeOffset(lifetime.Resolve(this, policy));
        return format.IsDefault
            ? FillGeneratedBatchAsync(pairs, deadline, startedAt, default(PlainFormat), token)
            : FillGeneratedBatchAsync(pairs, deadline, startedAt, format, token);
    }

    private async ValueTask<bool> FillGeneratedBatchAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] pairs, DateTimeOffset deadline, long startedAt, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var stored = true;
        var pending = pairs;
        var attempt = 0;
        while (pending.Length > 0)
        {
            if (attempt == FillAttempts)
            {
                return false;
            }

            var filled = await TryFillManyInternalAsync(pending, deadline, format, NewFence(Clock.GetElapsedTime(startedAt)), token).ConfigureAwait(false);
            List<KeyValuePair<CacheKey, T?>>? changed = null;
            for (var i = 0; i < pending.Length; i++)
            {
                if (filled[i].Outcome == FillOutcome.Unreadable)
                {
                    switch (await ReplaceUnreadableAsync(pending[i].Key, ToRedisKey(pending[i].Key, token), pending[i].Value, deadline, format, token, Clock.GetElapsedTime(startedAt)).ConfigureAwait(false))
                    {
                        case UnreadableReplace.Changed:
                            (changed ??= []).Add(pending[i]);
                            break;
                        case UnreadableReplace.Refused:
                            stored = false;
                            break;
                    }
                }

                stored &= filled[i].Outcome != FillOutcome.Failed;
            }

            pending = changed is null ? [] : [.. changed];
            attempt++;
        }

        return stored;
    }

    /// <summary>How long a batch's values live: the policy's, a duration or a deadline; with the option on, a deadline carries the anchor taken where it was built.</summary>
    private readonly record struct StoreLifetime(TimeSpan? Span, DateTimeOffset? At)
    {
        public StoreLifetime(TimeSpan span)
            : this(span, null)
        {
        }

        public StoreLifetime(DateTimeOffset at)
            : this(null, at)
        {
        }

        public WriteAnchor Anchor { get; private init; }

        /// <summary>A deadline whose anchor is taken now, beside the validation of <see cref="RedisCacheBase.CallerDuration(DateTimeOffset, string?)"/>.</summary>
        public static StoreLifetime AnchoredAt(RedisCache cache, DateTimeOffset at)
        {
            cache.CallerDurationAnchored(at, out var anchor);
            return new StoreLifetime(at) { Anchor = anchor };
        }

        /// <summary>The instant of the framed branch and its anchor: an At validated as <see cref="Resolve"/> does and answered itself, a duration captured now.</summary>
        public (DateTimeOffset Until, WriteAnchor Anchor) Until(RedisCache cache, CachePolicy? policy)
        {
            if (At is { } at)
            {
                cache.CallerDuration(at);
                return (at, Anchor);
            }

            var anchor = WriteAnchor.Capture(cache.Clock, Resolve(cache, policy), out var until);
            return (until, anchor);
        }

        public TimeSpan Resolve(RedisCache cache, CachePolicy? policy) =>
            this switch
            {
                { Span: { } expiration } => CallerDuration(expiration),
                { At: { } expiration } => cache.CallerDuration(expiration),
                _ => cache.PolicyDuration(policy),
            };
    }
}
