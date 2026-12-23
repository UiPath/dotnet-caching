namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The lease <c>mg:{g}:lead</c>: taken when free, renewed by its holder; a holder that cannot renew stops writing once the time it could rely on has run out.</summary>
internal sealed class LeaderLease(MoveScripts initialScripts, RedisKey key, KeyMoveStateOptions options, TimeProvider time)
{
    private volatile MoveScripts _scripts = initialScripts;
    private long _sentAt;
    private int _held;
    private long _term;

    public string Token { get; } = MoveScripts.NewNonce();

    public LeaseFence Fence => new(key, Token);

    /// <summary>True while the last successful take or renewal, counted from before it was sent, is younger than the lease lifetime.</summary>
    public bool HoldsLease => Volatile.Read(ref _held) == 1 && time.GetElapsedTime(Volatile.Read(ref _sentAt)) < options.LeaseTtl;

    /// <summary>How many times the lease was taken after it was not held.</summary>
    public long Term => Interlocked.Read(ref _term);

    /// <summary>Points the lease at scripts over a new connection; the token and the validity it already earned carry over.</summary>
    public void Rebind(MoveScripts scripts) => _scripts = scripts;

    /// <summary>One take or renewal; a failed call changes nothing, so the old validity runs out by itself.</summary>
    public async Task<bool> TryHoldAsync()
    {
        var held = HoldsLease;
        var sent = time.GetTimestamp();
        var code = await _scripts.LeaseAsync(key, Token, (long)options.LeaseTtl.TotalMilliseconds).ConfigureAwait(false);
        if (code == MoveScripts.LeaseHeldByAnother)
        {
            Volatile.Write(ref _held, 0);
            return false;
        }

        // Acquired also when this node thought it held the lease: Redis had lost the key, in a failover or because it ran out on the way.
        if (!held || code == MoveScripts.LeaseAcquired)
        {
            Interlocked.Increment(ref _term);
        }

        Volatile.Write(ref _sentAt, sent);
        Volatile.Write(ref _held, 1);
        return true;
    }

    public async Task ReleaseAsync()
    {
        Volatile.Write(ref _held, 0);
        await _scripts.LeaseReleaseAsync(key, Token).ConfigureAwait(false);
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                try
                {
                    await TryHoldAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is RedisException or TimeoutException)
                {
                    // The lease stays valid only for what the last renewal bought.
                }

                await Task.Delay(options.LeaseRenewInterval, time, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            await ReleaseAsync().ConfigureAwait(false);
        }
    }
}
