namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Keeps the marks fresh while a group moves or a generation was read a short time ago. One per node, started and stopped with it.</summary>
internal sealed class MarkTicker(MarkedGenerationSource source, IReadOnlyList<RecordSide> sides, Func<bool> moving, TimeProvider time) : IAsyncDisposable
{
    public static readonly TimeSpan Interval = TimeSpan.FromSeconds(2);

    private static readonly TimeSpan KeptAfterRead = TimeSpan.FromSeconds(60);

    private readonly CancellationTokenSource _stop = new();
    private readonly RedisValue[] _seen = new RedisValue[sides.Count];
    private Task _run = Task.CompletedTask;

    public void Start() => _run = Task.WhenAll(Enumerable.Range(0, sides.Count).Select(RunAsync));

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        await _run.ConfigureAwait(false);
        _stop.Dispose();
    }

    /// <summary>One look at the mark of a side, by its position in the list. It raises only when nobody did since the last look, so a fleet sends one raise per tick.</summary>
    internal async Task TickAsync(int index, CancellationToken cancellationToken)
    {
        try
        {
            if (!moving() && !source.ReadWithin(KeptAfterRead))
            {
                return;
            }

            var raisedAt = await source.RaisedAtAsync(sides[index], cancellationToken).ConfigureAwait(false);

            // A missing mark is left to the next read of a generation, so no ticker brings back the one that the end of a move removed.
            if (raisedAt.IsNull || raisedAt != _seen[index])
            {
                _seen[index] = raisedAt;
                return;
            }

            if (await source.RaiseAsync(sides[index], cancellationToken).ConfigureAwait(false) is { } own)
            {
                _seen[index] = own;
            }
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            // The next tick looks again. A mark that nobody raises gets a new id, which counts as a failover.
        }
    }

    private async Task RunAsync(int index)
    {
        using var timer = new PeriodicTimer(Interval, time);
        try
        {
            while (await timer.WaitForNextTickAsync(_stop.Token).ConfigureAwait(false))
            {
                await TickAsync(index, _stop.Token).ConfigureAwait(false);
            }
        }
        catch (Exception) when (_stop.IsCancellationRequested)
        {
            // The node stopped, and a command that was under way may fail with it.
        }
    }
}
