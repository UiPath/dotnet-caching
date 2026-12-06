namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const string ReasonDistributedTimeout = "distributed_timeout";

    /// <summary>
    /// The read of a get-or-add miss: the local tier unless it already missed, then the inner tier. Under
    /// <see cref="CachePolicy.FailSafeDistributedReadTimeout"/>, with a value kept for the key, that value once the read has run that long.
    /// </summary>
    /// <remarks>A read that completes at once, or a policy without the option, pays one field check.</remarks>
    private ValueTask<ICacheEntry<T?>> ReadForMissAsync<T>(CacheEntryOptions options, CachePolicy policy, bool localMissed)
    {
        var read = localMissed ? Layered<T>().FetchInnerAsync(options, policy) : GetCacheEntryInnerAsync<T>(options, policy);
        if (read.IsCompleted || policy.FailSafeDistributedReadTimeout is not { Ticks: > 0 } timeout)
        {
            return read;
        }

        return ReadWithinAsync(read.AsTask(), timeout, options, policy);
    }

    /// <summary>
    /// The read raced with the soft timeout. The read is not cancelled: it keeps its shared run, so a late hit still fills the local tier.
    /// A cold key, or a cancelled call, waits for the read, which keeps its own bounds.
    /// </summary>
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

        // Read again: a removal or a write while the read ran may have ended the kept value.
        if (!options.Token.IsCancellationRequested && TryGetStale<T>(name, policy, out var current, out var kept))
        {
            read.Forget();
            return ServeStale(Logged(options, typeof(T)), current, kept, policy, ReasonDistributedTimeout, null);
        }

        return await read.ConfigureAwait(false);
    }
}
