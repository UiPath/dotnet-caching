namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Runs the gate's inventory scan off the gate, one at a time, and reuses scans and stable inventory refusals for the same generation and layout.</summary>
internal sealed class InstanceInventoryCache(TimeProvider time)
{
    public const string Pending = "inventory_pending";

    private static readonly TimeSpan RetryWindow = TimeSpan.FromMinutes(5);

    private readonly Lock _sync = new();
    private Attempt? _last;
    private long _started;
    private (string? Key, long After) _fence;
    private (ServerGeneration Generation, ClusterLayout Layout)? _servers;
    private long? _changed;

    /// <summary>The last scan started, finished or not, for tests.</summary>
    internal Task Running
    {
        get
        {
            lock (_sync)
            {
                return _last?.Read ?? Task.CompletedTask;
            }
        }
    }

    /// <summary>The span of the last scan started, finished or not.</summary>
    internal ScanSpan? Span
    {
        get
        {
            lock (_sync)
            {
                return _last is { } last ? last.Span with { Changed = _changed } : null;
            }
        }
    }

    /// <summary>Makes a fenced read accept only a scan begun after now.</summary>
    public void Renew()
    {
        lock (_sync)
        {
            _fence = (_fence.Key, _started);
        }
    }

    public Task<(InstanceInventory Inventory, bool Reused)> ReadAsync(
        ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes, GateInventoryRead request, Func<CancellationToken, Task<InstanceInventory>> read, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Attempt attempt;
        Attempt? replaced = null;
        bool reused;
        lock (_sync)
        {
            var usable = Matching(request, generation, layout, foreignSourceKeyListingMaxBytes) && !_last!.Read.IsCanceled && (request.Held || Recent(_last));
            var fresh = usable && Accepted(_last!, request);
            reused = !fresh;
            if (request.Refresh || request.Fence is not null ? !fresh : !usable)
            {
                replaced = _last;
                _last = Start(generation, layout, foreignSourceKeyListingMaxBytes, request.Allowed?.Signature, request.Shape, read, cancellationToken);
                reused = false;
            }

            attempt = _last!;
            if (attempt.Read.IsFaulted && attempt.Read.Exception?.InnerException is not InstanceForeignSourceKeyListingLimitException)
            {
                // A transient failure is evidence once; the next read scans again.
                _last = null;
            }
        }

        if (replaced is { Read.IsCompleted: false })
        {
            replaced.Stop();
        }

        return attempt.Read.IsCompleted ? ResultAsync(attempt, reused) : throw new InstanceEvidenceException(Pending);
    }

    private static async Task<(InstanceInventory Inventory, bool Reused)> ResultAsync(Attempt attempt, bool reused) => (await attempt.Read.ConfigureAwait(false), reused);

    // Called under the lock; a matching scan still running is pending.
    private bool Matching(GateInventoryRead request, ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes)
    {
        if (request.Fence is { } fence && fence != _fence.Key)
        {
            _fence = (fence, _started);
        }

        var matching = _last is { } last && last.Matches(generation, layout, foreignSourceKeyListingMaxBytes, request.Allowed?.Signature, request.Shape);
        if (matching && !_last!.Read.IsCompleted)
        {
            throw new InstanceEvidenceException(Pending);
        }

        return matching;
    }

    private bool Accepted(Attempt attempt, GateInventoryRead request) =>
        (Fresh(attempt) || (request.Held && attempt.Read.IsCompleted)) && (request.Fence is null || attempt.Number > _fence.After);

    private Attempt Start(ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes, string? allowed, (bool DistinctMovable, bool InPlaceAsBefore, bool NameSamples, bool UnclaimedAsBefore, bool ForeignAsBefore) shape, Func<CancellationToken, Task<InstanceInventory>> read, CancellationToken cancellationToken)
    {
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var ended = new StrongBox<long>();
        var began = time.GetTimestamp();
        if (_servers is { } servers && (servers.Generation != generation || !layout.SamePrimaries(servers.Layout)))
        {
            _changed = began;
        }

        _servers = (generation, layout);
        var operation = StampAsync(read, ended, stop);
        return new Attempt(generation, layout, foreignSourceKeyListingMaxBytes, allowed, shape, operation, began, ended, ++_started, stop);
    }

    // The end is stamped before the scan's task completes, so a finished scan always has it.
    private async Task<InstanceInventory> StampAsync(Func<CancellationToken, Task<InstanceInventory>> read, StrongBox<long> ended, CancellationTokenSource stop)
    {
        try
        {
            return await read(stop.Token).ConfigureAwait(false);
        }
        finally
        {
            ended.Value = time.GetTimestamp();
            stop.Dispose();
        }
    }

    private bool Fresh(Attempt attempt) => attempt.Read.IsCompleted && time.GetElapsedTime(attempt.Ended.Value) < InventoryMoverStatus.ReuseFor;

    private bool Recent(Attempt attempt) => !attempt.Read.IsCompleted || time.GetElapsedTime(attempt.Ended.Value) < RetryWindow;

    private sealed record Attempt(ServerGeneration Generation, ClusterLayout Layout, long? ForeignSourceKeyListingMaxBytes, string? Allowed, (bool DistinctMovable, bool InPlaceAsBefore, bool NameSamples, bool UnclaimedAsBefore, bool ForeignAsBefore) Shape, Task<InstanceInventory> Read, long Began, StrongBox<long> Ended, long Number, CancellationTokenSource Cancellation)
    {
        public ScanSpan Span => new(Began, Read.IsCompleted ? Ended.Value : null);

        public bool Matches(ServerGeneration generation, ClusterLayout layout, long? foreignSourceKeyListingMaxBytes, string? allowed, (bool DistinctMovable, bool InPlaceAsBefore, bool NameSamples, bool UnclaimedAsBefore, bool ForeignAsBefore) shape) =>
            Generation == generation && ForeignSourceKeyListingMaxBytes == foreignSourceKeyListingMaxBytes && Allowed == allowed && Shape == shape && layout.SamePrimaries(Layout);

        // A scan for another generation or layout is no evidence any more.
        public void Stop()
        {
            try
            {
                Cancellation.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // It finished meanwhile.
            }
        }
    }
}
