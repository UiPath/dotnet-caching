namespace UiPath.Caching.FeatureFlags;

/// <summary>Runs one tick at once and then every interval until it is cancelled or disposed; nothing escapes the loop.</summary>
internal sealed class PollLoop(TimeSpan interval, TimeProvider time, Func<CancellationToken, ValueTask> tick) : IPolledSource
{
    private readonly CancellationTokenSource _stopping = new();
    private readonly TaskCompletionSource _firstRefresh = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private PeriodicTimer? _timer;
    private Task? _loop;

    public Task FirstRefresh => _firstRefresh.Task;

    public void Start(CancellationToken cancellationToken)
    {
        if (_timer is not null)
        {
            throw new InvalidOperationException("The poller is already started.");
        }

        var timer = _timer = new PeriodicTimer(interval, time);
        var linked = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token, cancellationToken);
        _loop = Task.Run(() => LoopAsync(timer, linked), CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        await _stopping.CancelAsync().ConfigureAwait(false);
        _timer?.Dispose();
        if (_loop is not null)
        {
            await _loop.ConfigureAwait(false);
        }

        _firstRefresh.TrySetResult();
        _stopping.Dispose();
    }

    private async Task LoopAsync(PeriodicTimer timer, CancellationTokenSource linked)
    {
        using (linked)
        {
            var token = linked.Token;
            try
            {
                do
                {
                    await TickAsync(token).ConfigureAwait(false);
                    _firstRefresh.TrySetResult();
                }
                while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false));
            }
            catch (OperationCanceledException)
            {
                // Stopped.
            }
            finally
            {
                timer.Dispose();
                _firstRefresh.TrySetResult();
            }
        }
    }

    private async ValueTask TickAsync(CancellationToken cancellationToken)
    {
        try
        {
            await tick(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            // A handler that throws must not end the polling.
        }
    }
}
