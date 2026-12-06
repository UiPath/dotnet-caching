namespace UiPath.Caching.Migration;

/// <summary>Holds the source writer fence through confirmed settlement or the bound on an uncertain send.</summary>
internal sealed class SourceMoveWriteAdmission(IAsyncDisposable lease, TimeProvider clock, TimeSpan settlement) : IAsyncDisposable
{
    private const string AdmissionRefused = "The source did not grant a move write admission.";
    private const string AdmissionTimedOut = "The source did not grant a move write admission in time.";

    private static readonly TimeSpan MaxDelay = TimeSpan.FromDays(30);

    private TimeSpan _remaining = settlement;

    public static async ValueTask<SourceMoveWriteAdmission> AcquireAsync<T>(IClearableKeyMoveSource<T> source, TimeProvider clock, TimeSpan timeout, TimeSpan settlement, CancellationToken cancellationToken)
        where T : class =>
        await TryAcquireAsync(source, clock, timeout, settlement, wait: true, cancellationToken).ConfigureAwait(false)
        ?? throw new CacheUnavailableException(AdmissionRefused);

    public static async ValueTask<SourceMoveWriteAdmission?> TryAcquireAsync<T>(IClearableKeyMoveSource<T> source, TimeProvider clock, TimeSpan timeout, TimeSpan settlement, bool wait, CancellationToken cancellationToken)
        where T : class
    {
        cancellationToken.ThrowIfCancellationRequested();
        var bound = source.SettleWithin is { } sourceBound && sourceBound > settlement ? sourceBound : settlement;
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = stop.Token;
        // Take the budget before dispatch so a stalled invocation also consumes it.
        var deadline = clock.After(timeout);
        var acquisition = Task.Run(() => RequestGrantAsync(source, wait, token), token);
        try
        {
            var grant = await WaitForGrantAsync(acquisition, clock, deadline, cancellationToken).ConfigureAwait(false);
            if (grant.Pending is null)
            {
                stop.Dispose();
                return grant.Held is { } held ? new SourceMoveWriteAdmission(held, clock, bound) : null;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The caller can stop waiting before the adapter returns a grant.
        }

        CancelAndDisposeAsync(stop).Forget();
        ReleaseLateGrantAsync(acquisition).Forget();
        cancellationToken.ThrowIfCancellationRequested();
        return null;
    }

    public void Settled() => _remaining = TimeSpan.Zero;

    public void Settle(WriteResult result)
    {
        if (result.Outcome != WriteOutcome.Unknown)
        {
            Settled();
        }
        else if (result.SettleWithin is { } bound && bound > _remaining)
        {
            _remaining = bound;
        }
    }

    public ValueTask DisposeAsync()
    {
        if (_remaining <= TimeSpan.Zero)
        {
            return ReleaseAsync(lease);
        }

        ReleaseAfterAsync(clock.After(_remaining)).Forget();
        return ValueTask.CompletedTask;
    }

    internal static Task<T> WaitForGrantAsync<T>(Task<T> grant, TimeProvider clock, long deadline, CancellationToken cancellationToken)
    {
        var remaining = clock.Until(deadline);
        // WaitAsync reuses an already-completed task without scheduling a timer.
        return remaining > TimeSpan.Zero
            ? grant.WaitAsync(remaining, clock, cancellationToken)
            : Task.FromException<T>(new TimeoutException(AdmissionTimedOut));
    }

    private static async Task<Grant> RequestGrantAsync<T>(IClearableKeyMoveSource<T> source, bool wait, CancellationToken cancellationToken)
        where T : class
    {
        var acquisition = source.AcquireMoveWriteAsync(cancellationToken);
        return !wait && !acquisition.IsCompleted
            ? new Grant(null, acquisition.AsTask())
            : new Grant(await acquisition.ConfigureAwait(false), null);
    }

    private static async Task CancelAndDisposeAsync(CancellationTokenSource stop)
    {
        using (stop)
        {
            await stop.CancelAsync().ConfigureAwait(false);
        }
    }

    private static async Task ReleaseLateGrantAsync(Task<Grant> acquisition)
    {
        var grant = await acquisition.ConfigureAwait(false);
        var held = grant.Pending is { } pending ? await pending.ConfigureAwait(false) : grant.Held;
        if (held is not null)
        {
            await ReleaseAsync(held).ConfigureAwait(false);
        }
    }

    private static async ValueTask ReleaseAsync(IAsyncDisposable held)
    {
        try
        {
            await held.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Cleanup cannot replace the outcome of an already dispatched mutation.
            RouterTelemetry.CountMoveWriteReleaseFailure();
        }
    }

    private async Task ReleaseAfterAsync(long until)
    {
        while (clock.Until(until) is { Ticks: > 0 } left)
        {
            await Task.Delay(left < MaxDelay ? left : MaxDelay, clock, CancellationToken.None).ConfigureAwait(false);
        }

        await ReleaseAsync(lease).ConfigureAwait(false);
    }

    private readonly record struct Grant(IAsyncDisposable? Held, Task<IAsyncDisposable?>? Pending);
}
