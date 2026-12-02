namespace UiPath.Caching.FeatureFlags;

/// <summary>A flag read in the background and cached, so a hot path reads a field and never awaits.</summary>
internal sealed class PolledFlag : IPolledSource
{
    private readonly Func<CancellationToken, ValueTask<bool>> _read;
    private readonly PollLoop _loop;
    private volatile bool _value;
    private volatile bool _hasRead;
    private volatile bool _lastReadFailed;
    private volatile Exception? _lastFailure;

    public PolledFlag(Func<CancellationToken, ValueTask<bool>> read, TimeSpan interval, TimeProvider time)
    {
        _read = read;
        _loop = new PollLoop(interval, time, TickAsync);
    }

    public event Action? Changed;

    /// <summary>The last value read successfully; false before the first read.</summary>
    public bool Value => _value;

    /// <summary>Whether a read has succeeded at least once.</summary>
    public bool Read => _hasRead;

    public bool LastReadFailed => _lastReadFailed;

    public Exception? LastFailure => _lastFailure;

    /// <summary>Completes once the first read has ended, whether it succeeded or not, or the loop has ended.</summary>
    public Task FirstRefresh => _loop.FirstRefresh;

    /// <summary>Reads once; true when <see cref="Value"/>, <see cref="Read"/> or <see cref="LastReadFailed"/> changed. A failed read keeps the value.</summary>
    public async ValueTask<bool> RefreshAsync(CancellationToken cancellationToken)
    {
        var value = _value;
        var failed = false;
        Exception? failure = null;
        try
        {
            value = await _read(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            failed = true;
            failure = ex;
        }

        var changed = value != _value || failed != _lastReadFailed || (!failed && !_hasRead);
        _lastFailure = failure;
        _value = value;
        _lastReadFailed = failed;
        _hasRead |= !failed;
        if (changed)
        {
            Changed?.Invoke();
        }

        return changed;
    }

    /// <summary>Reads at once and then every interval until <paramref name="cancellationToken"/> or <see cref="DisposeAsync"/> stops it; nothing escapes the loop.</summary>
    public void Start(CancellationToken cancellationToken) => _loop.Start(cancellationToken);

    public ValueTask DisposeAsync() => _loop.DisposeAsync();

    private async ValueTask TickAsync(CancellationToken cancellationToken) => _ = await RefreshAsync(cancellationToken).ConfigureAwait(false);
}
