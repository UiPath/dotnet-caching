namespace UiPath.Caching.Migration;

/// <summary>Keeps the router's entry in the node hash: every interval, at once on a mode change, retried with backoff, never throwing to a caller.</summary>
internal sealed partial class RouterAdvertiser(
    RouterAdvertisementStore store,
    string nodeId,
    string build,
    IReadOnlyList<IAdvertisementTokens> sources,
    TimeSpan interval,
    TimeSpan livenessWindow,
    TimeProvider clock,
    ILogger logger) : IDisposable
{
    private const int PruneEvery = 10;
    private static readonly TimeSpan FirstRetry = TimeSpan.FromMilliseconds(500);

    private readonly Lock _lifetimeGate = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _writing = new(1, 1);
    private TaskCompletionSource _nudge = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _loop;
    private int _left;
    private bool _capped;

    public string Field { get; } = nodeId + RouterAdvertisement.FieldSuffix;

    /// <summary>As the library's advertisements: the liveness window plus two intervals.</summary>
    public TimeSpan Fresh { get; } = livenessWindow + TimeSpan.FromTicks(interval.Ticks * 2);

    public TimeSpan Gone => TimeSpan.FromTicks(Math.Max(interval.Ticks * 10, Fresh.Ticks * 2));

    public bool Stopped => Volatile.Read(ref _left) == 1;

    /// <summary>A second node hash that gets every entry the store gets, such as the one on an instance move's source; its failures are logged only.</summary>
    public RouterAdvertisementStore? Mirror { get; init; }

    internal Task Shutdown { get; private set; } = Task.CompletedTask;

    public void Start()
    {
        lock (_lifetimeGate)
        {
            if (!Stopped && _loop is null)
            {
                _loop = Task.Run(LoopAsync, CancellationToken.None);
            }
        }
    }

    /// <summary>Asks for a write now, for a change a reader should see before the next interval.</summary>
    public void Nudge() => Volatile.Read(ref _nudge).TrySetResult();

    public RouterAdvertisement Current()
    {
        var tokens = new List<string>();
        foreach (var source in sources)
        {
            source.AddTo(tokens);
        }

        return new RouterAdvertisement(nodeId, build, tokens, Volatile.Read(ref _left) == 1);
    }

    /// <summary>One write; false when it failed, which is logged and left to the next attempt.</summary>
    public async Task<bool> WriteAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _writing.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await WriteStoresAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }
            finally
            {
                _writing.Release();
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !Stopped)
        {
            LogWriteFailed(ex);
            return false;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    /// <summary>Stops the loop and writes the departing entry once, within <paramref name="bound"/>; an entry that is not replaced expires on its own.</summary>
    public async Task StopAsync(TimeSpan bound)
    {
        if (!TryBeginStop(out var loop))
        {
            return;
        }

        var cancellation = CancelAndDisposeWhenDone(loop);
        using var timeout = new CancellationTokenSource(bound, clock);
        await cancellation.ConfigureAwait(false);
        try
        {
            await loop.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A loop stuck past the bound is left behind, and one that faulted was logged; neither holds the stop.
        }

        try
        {
            await _writing.WaitAsync(timeout.Token).ConfigureAwait(false);
            try
            {
                await WriteStoresAsync(timeout.Token).ConfigureAwait(false);
            }
            finally
            {
                _writing.Release();
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDepartingWriteFailed(ex);
        }
    }

    public void Dispose()
    {
        if (TryBeginStop(out var loop))
        {
            _ = CancelAndDisposeWhenDone(loop);
        }
    }

    internal static TimeSpan Backoff(int failures, TimeSpan interval) =>
        TimeSpan.FromTicks(Math.Min(interval.Ticks, FirstRetry.Ticks << Math.Min(failures - 1, 16)));

    private bool TryBeginStop(out Task loop)
    {
        lock (_lifetimeGate)
        {
            loop = _loop ?? Task.CompletedTask;
            if (Stopped)
            {
                return false;
            }

            Volatile.Write(ref _left, 1);
            return true;
        }
    }

    private Task CancelAndDisposeWhenDone(Task loop)
    {
        var cancellation = _stop.CancelAsync();
        Shutdown = Task.WhenAll(loop, cancellation).ContinueWith(
            DisposeStopSource, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return cancellation;
    }

    private void DisposeStopSource(Task completed)
    {
        _ = completed.Exception;
        _stop.Dispose();
    }

    private async Task LoopAsync()
    {
        try
        {
            await RunAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !_stop.IsCancellationRequested)
        {
            LogLoopStopped(ex);
        }
    }

    private async Task RunAsync()
    {
        var failures = 0;
        var writes = 0;
        var delay = TimeSpan.Zero;
        while (!_stop.IsCancellationRequested)
        {
            // After a failure the backoff holds even when a change asks for a write; the retry carries the change.
            if (!await WaitAsync(delay, honorNudge: failures == 0).ConfigureAwait(false))
            {
                return;
            }

            var written = await WriteAsync(_stop.Token).ConfigureAwait(false);
            var capped = Volatile.Read(ref _capped);
            if (written)
            {
                failures = 0;
                delay = interval;
                if (++writes % PruneEvery == 0)
                {
                    // A mirror whose cap ended this write would hold its prune for one interval more, so its prune waits for a pass it answers. A cap that ends a prune comes off the wait as one that ends a write.
                    capped |= await PruneAsync(mirrorToo: !capped).ConfigureAwait(false);
                }
            }
            else
            {
                delay = Backoff(++failures, interval);
            }

            // A write that a cap ended has taken one interval already, so that interval comes off the wait: the entry on the instance that answers is refreshed about once per interval, and not every two.
            if (capped && delay > TimeSpan.Zero)
            {
                delay = delay > interval ? delay - interval : TimeSpan.Zero;
            }
        }
    }

    /// <summary>False once stopping.</summary>
    private async Task<bool> WaitAsync(TimeSpan delay, bool honorNudge)
    {
        var nudge = Volatile.Read(ref _nudge);
        using var wake = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        try
        {
            var delayed = Task.Delay(delay, clock, wake.Token);
            await (honorNudge ? Task.WhenAny(delayed, nudge.Task) : Task.WhenAny(delayed)).ConfigureAwait(false);
        }
        finally
        {
            await wake.CancelAsync().ConfigureAwait(false);
        }

        if (nudge.Task.IsCompleted)
        {
            Interlocked.CompareExchange(ref _nudge, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), nudge);
        }

        return !_stop.IsCancellationRequested;
    }

    private async Task WriteStoresAsync(CancellationToken cancellationToken)
    {
        var current = Current();
        Volatile.Write(ref _capped, false);

        // With no mirror there is no other entry to keep fresh, so the write has the bounds of the store alone.
        if (Mirror is null)
        {
            await store.WriteAsync(Field, current, cancellationToken).ConfigureAwait(false);
            return;
        }

        // Both at once and each capped at one interval: the store and the move's source are different instances, and one that is down or hangs must not stale the entry on the other.
        var mirrored = WriteMirrorAsync(current, cancellationToken);
        try
        {
            using var cap = new CancellationTokenSource(interval, clock);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, cap.Token);
            try
            {
                await store.WriteAsync(Field, current, linked.Token).WaitAsync(linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cap.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                Volatile.Write(ref _capped, true);
                throw new TimeoutException($"The write did not finish within {interval}.");
            }
        }
        finally
        {
            await mirrored.ConfigureAwait(false);
        }
    }

    /// <summary>Never throws but <see cref="OutOfMemoryException"/>: a mirror that cannot be written is logged and left to the next write.</summary>
    private async Task WriteMirrorAsync(RouterAdvertisement current, CancellationToken cancellationToken)
    {
        if (Mirror is not { } mirror)
        {
            return;
        }

        // Capped at one interval, so a mirror that hangs holds this write, and the next refresh, by no more.
        using var cap = new CancellationTokenSource(interval, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, cap.Token);
        try
        {
            await mirror.WriteAsync(Field, current, linked.Token).WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            if (cap.IsCancellationRequested)
            {
                Volatile.Write(ref _capped, true);
            }

            LogMirrorWriteFailed(ex);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A stop ended the write; the entry on the mirror expires on its own.
            _ = ex;
        }
    }

    /// <summary>True when a cap ended a prune. Both at once, so an instance that hangs holds the loop for one interval and not two.</summary>
    private async Task<bool> PruneAsync(bool mirrorToo)
    {
        if (Mirror is not { } mirror)
        {
            // With no mirror there is no other entry to keep fresh, so the prune has the bounds of the store alone.
            await PruneOneAsync(store, _stop.Token).ConfigureAwait(false);
            return false;
        }

        var capped = await Task.WhenAll(PruneCappedAsync(store), mirrorToo ? PruneCappedAsync(mirror) : Task.FromResult(false)).ConfigureAwait(false);
        return capped[0] || capped[1];
    }

    /// <summary>True when the cap ended the prune.</summary>
    private async Task<bool> PruneCappedAsync(RouterAdvertisementStore target)
    {
        // Capped at one interval, so an instance that hangs in a prune does not stale the entry on the other.
        using var cap = new CancellationTokenSource(interval, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token, cap.Token);
        await PruneOneAsync(target, linked.Token).ConfigureAwait(false);
        return cap.IsCancellationRequested && !_stop.IsCancellationRequested;
    }

    /// <summary>Never throws but <see cref="OutOfMemoryException"/>: a prune that fails is logged and left to the next pass.</summary>
    private async Task PruneOneAsync(RouterAdvertisementStore target, CancellationToken cancellationToken)
    {
        try
        {
            var entries = await target.ReadAsync(cancellationToken).WaitAsync(cancellationToken).ConfigureAwait(false);
            await target.PruneAsync([.. entries.Where(e => e.Age > Gone).Select(e => (e.Field, e.Stamp))], cancellationToken).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogPruneFailed(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router's node advertisement could not be written; retrying.")]
    private partial void LogWriteFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The router's departing advertisement could not be written; its entry expires on its own.")]
    private partial void LogDepartingWriteFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Error, Message = "The router's node advertisement loop stopped; its entry expires on its own.")]
    private partial void LogLoopStopped(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router's node advertisement could not be written on the mirror; the next write retries.")]
    private partial void LogMirrorWriteFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Stale router advertisements could not be pruned; the next pass retries.")]
    private partial void LogPruneFailed(Exception exception);
}
