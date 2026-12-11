namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>The read of a get-or-add miss: the local tier unless it already missed, then the inner tier. Under <see cref="CachePolicy.FailSafeDistributedReadTimeout"/> with a kept value, a read that runs that long is left to finish and the caller generates, where <see cref="CachePolicy.FailSafeTimeout"/> and fail-safe decide whether the kept value is served.</summary>
    private ValueTask<ICacheEntry<T?>> ReadForMissAsync<T>(CacheEntryOptions options, CachePolicy policy, bool localMissed)
    {
        var read = localMissed ? Layered<T>().FetchInnerAsync(options, policy) : GetCacheEntryInnerAsync<T>(options, policy);
        if (read.IsCompleted || policy.FailSafeDistributedReadTimeout is not { Ticks: > 0 } timeout || DistributedLockOn(policy.Lock))
        {
            return read;
        }

        return ReadWithinAsync(read.AsTask(), timeout, options, policy);
    }

    /// <summary>The read raced with the soft timeout. It is not cancelled and keeps its shared run, so a late hit still fills the local tier; a cold key or a cancelled call waits for the read, which keeps its own bounds.</summary>
    private async ValueTask<ICacheEntry<T?>> ReadWithinAsync<T>(Task<ICacheEntry<T?>> read, TimeSpan timeout, CacheEntryOptions options, CachePolicy policy)
    {
        var name = options.CacheKey.Name;
        if (options.Token.IsCancellationRequested || !TryGetStale<T>(name, policy, out _, out _))
        {
            return await read.ConfigureAwait(false);
        }

        using var timer = new CancellationTokenSource();
        // Task.Delay throws beyond about 49.7 days.
        var elapsed = Task.Delay(BoundedTimeout(timeout), _clock, timer.Token);
        if (await Task.WhenAny(read, elapsed).ConfigureAwait(false) == read)
        {
            await timer.CancelAsync().ConfigureAwait(false);
            return await read.ConfigureAwait(false);
        }

        // A read that ended as the timer fired still answers. Look again otherwise: a removal while the read ran may have ended the kept value.
        if (!read.IsCompleted && !options.Token.IsCancellationRequested && TryGetStale<T>(name, policy, out _, out _))
        {
            read.Forget();
            return UnansweredRead<T>.Instance;
        }

        return await read.ConfigureAwait(false);
    }
}
