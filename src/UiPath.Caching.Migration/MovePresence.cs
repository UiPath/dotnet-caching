namespace UiPath.Caching.Migration;

/// <summary>The entry of a starting process in the node list of the source instance, under a field of its own, so an instance move does not start while the process may still come up with the key move.</summary>
/// <remarks>It stands until the router's own entry is in the same list, or until the owner disposes it.</remarks>
internal sealed partial class MovePresence(
    RouterAdvertisementStore store,
    string nodeId,
    RouterAdvertisement entry,
    TimeSpan interval,
    TimeSpan retryPause,
    TimeSpan bound,
    TimeProvider clock) : IAsyncDisposable
{
    private readonly string _field = nodeId + RouterAdvertisement.StartingSuffix;
    private readonly CancellationTokenSource _stop = new();
    private readonly TaskCompletionSource<(string Field, ILogger Logger)> _listed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _gate = new();
    private Task _keeping = Task.CompletedTask;
    private Task? _disposing;
    private long? _since;
    private bool _handedOver;
    private bool _warned;

    public string Field => _field;

    /// <summary>How long the entry has stood without a gap, counted from its first acknowledged write; zero when it does not stand.</summary>
    public TimeSpan Stood => _since is { } since ? clock.GetElapsedTime(since) : TimeSpan.Zero;

    public bool Disposed
    {
        get
        {
            lock (_gate)
            {
                return _disposing is not null;
            }
        }
    }

    /// <summary>Writes or refreshes the entry; false when the instance did not take it in time.</summary>
    public async Task<bool> WriteAsync(CancellationToken cancellationToken)
    {
        using var late = new CancellationTokenSource(bound, clock);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, late.Token);
        try
        {
            // An entry the instance lost left a gap in which the move could start, so its time counts from this write again.
            if (_since is not null && !await store.HoldsAsync(_field, limit.Token).ConfigureAwait(false))
            {
                _since = null;
            }

            await store.WriteAsync(_field, entry, limit.Token).ConfigureAwait(false);
            _since ??= clock.GetTimestamp();
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>Keeps the entry fresh until it has stood for <paramref name="settle"/>; returns early when a refresh fails or finds the entry gone.</summary>
    public async Task HoldAsync(TimeSpan settle, CancellationToken cancellationToken)
    {
        var since = _since;
        while (since is not null && since == _since && settle - Stood is { Ticks: > 0 } left)
        {
            if (left <= interval)
            {
                await Task.Delay(left, clock, cancellationToken).ConfigureAwait(false);
                return;
            }

            await Task.Delay(interval, clock, cancellationToken).ConfigureAwait(false);
            if (!await WriteAsync(cancellationToken).ConfigureAwait(false))
            {
                return;
            }
        }
    }

    /// <summary>Keeps the entry fresh from now on, in the background.</summary>
    public void Keep()
    {
        lock (_gate)
        {
            if (_disposing is null)
            {
                _keeping = Task.Run(KeepAsync, CancellationToken.None);
            }
        }
    }

    /// <summary>The router wrote its own entry as <paramref name="routerField"/>: this one goes once that one is seen beside it.</summary>
    public void HandOver(string routerField, ILogger logger) => _listed.TrySetResult((routerField, logger));

    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            return new ValueTask(_disposing ??= StopAsync());
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router's entry is not in the node list the move mode pick wrote to on the source instance, so the entry of the pick stays. Check that the router's connection and the instance move's Source name the same database and key prefix.")]
    private static partial void LogRouterNotListed(ILogger logger);

    private async Task KeepAsync()
    {
        var delay = interval;
        var tried = false;
        try
        {
            while (true)
            {
                await WaitAsync(delay, tried).ConfigureAwait(false);
                if (_listed.Task.IsCompletedSuccessfully)
                {
                    tried = true;
                    if (await RouterListedAsync().ConfigureAwait(false))
                    {
                        // Tried until it is gone: an entry left behind would hold the start of the instance move until it ages out.
                        _handedOver = await RemoveAsync().ConfigureAwait(false);
                        if (_handedOver)
                        {
                            return;
                        }

                        delay = retryPause;
                        continue;
                    }
                }

                delay = await WriteAsync(_stop.Token).ConfigureAwait(false) ? interval : retryPause;
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            // Disposed: the stop removes the entry.
        }
    }

    private async Task<bool> RouterListedAsync()
    {
        var (field, logger) = await _listed.Task.ConfigureAwait(false);
        var seen = await TryAsync(token => store.HoldsAsync(field, token)).ConfigureAwait(false);
        if (seen == false && !_warned)
        {
            _warned = true;
            LogRouterNotListed(logger);
        }

        return seen == true;
    }

    // The hand over ends the first wait at once; after a try that did not end it, the next one waits its turn.
    private async Task WaitAsync(TimeSpan delay, bool tried)
    {
        using var wake = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        var delayed = Task.Delay(delay, clock, wake.Token);
        await (tried ? delayed : Task.WhenAny(delayed, _listed.Task)).ConfigureAwait(false);
        await wake.CancelAsync().ConfigureAwait(false);
        _stop.Token.ThrowIfCancellationRequested();
    }

    private async Task StopAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);

        // A refresh under way ends first, so it cannot put the entry back after the removal.
        await _keeping.ConfigureAwait(false);
        if (!_handedOver)
        {
            await RemoveAsync().ConfigureAwait(false);
        }

        _stop.Dispose();
    }

    // Best effort: an entry that stays ages out as the one of a process that crashed does.
    private async Task<bool> RemoveAsync() =>
        await TryAsync(async token =>
        {
            await store.RemoveAsync(_field, token).ConfigureAwait(false);
            return true;
        }).ConfigureAwait(false) == true;

    /// <summary>Null when the instance did not answer in time.</summary>
    private async Task<bool?> TryAsync(Func<CancellationToken, Task<bool>> command)
    {
        using var late = new CancellationTokenSource(bound, clock);
        try
        {
            return await command(late.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }
}
