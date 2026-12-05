namespace UiPath.Caching.KeyMove;

/// <summary>Reuses scans and stable inventory refusals for the same generation and layout.</summary>
internal sealed class InstanceInventoryCache(TimeProvider time)
{
    private static readonly TimeSpan RetryWindow = TimeSpan.FromMinutes(5);

    private readonly object _sync = new();
    private Attempt? _last;

    public async Task<(InstanceInventory Inventory, bool Reused)> ReadAsync(
        ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes, bool refresh, Func<Task<InstanceInventory>> read, CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Attempt attempt;
            bool reused;
            lock (_sync)
            {
                reused = !refresh && CanReuse(generation, layout, foreignSourceKeyListingMaxBytes);
                if (!reused)
                {
                    var operation = read();
                    var finished = operation.ContinueWith(_ => time.GetTimestamp(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                    _last = new Attempt(generation, layout, foreignSourceKeyListingMaxBytes, operation, finished);
                }

                attempt = _last!;
            }

            try
            {
                return (await attempt.Read.WaitAsync(cancellationToken).ConfigureAwait(false), reused);
            }
            catch (OperationCanceledException) when (reused && !cancellationToken.IsCancellationRequested)
            {
                // A joined scan belongs to an earlier caller. A cancellation from that caller gives this one no evidence.
                Remove(attempt);
            }
        }
    }

    private bool CanReuse(ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes) =>
        _last is { Read.IsCanceled: false } previous && previous.Generation == generation &&
        previous.ForeignSourceKeyListingMaxBytes == foreignSourceKeyListingMaxBytes &&
        (!previous.Read.IsFaulted || previous.Read.Exception?.InnerException is InstanceForeignSourceKeyListingLimitException) &&
        (!previous.Finished.IsCompletedSuccessfully || time.GetElapsedTime(previous.Finished.Result) < RetryWindow) &&
        layout.SamePrimaries(previous.Layout);

    private void Remove(Attempt cancelled)
    {
        lock (_sync)
        {
            if (ReferenceEquals(_last, cancelled))
            {
                _last = null;
            }
        }
    }

    private sealed record Attempt(ServerGeneration Generation, ClusterLayout Layout, long? ForeignSourceKeyListingMaxBytes, Task<InstanceInventory> Read, Task<long> Finished);
}
