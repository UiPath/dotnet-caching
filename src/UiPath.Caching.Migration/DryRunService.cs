using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Runs the dry run of a group on request and stores its report beside the group's state.</summary>
internal sealed class DryRunService(KeyMoveSetup setup, KeyMoveNode node, Func<string, MoveSide, DryRunner> createRunner, TimeProvider time)
{
    /// <param name="direction"><c>fwd</c> reads the in-place keys and stores a report without the leader's identity, so the start gate does not take it; <c>rev</c> counts the standard keys by ownership and stores no stamp.</param>
    public async Task<DryRunReport> RunAsync(string group, string direction, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(group);
        if (!setup.Groups.Any(g => g.Name == group))
        {
            throw new ArgumentException($"'{group}' is not a key move group of this router.", nameof(group));
        }

        if (direction is not ("fwd" or "rev"))
        {
            throw new ArgumentException($"'{direction}' is not a direction: use fwd or rev.", nameof(direction));
        }

        var store = node.Runtime?.Store ?? throw new InvalidOperationException("The key move node is not running.");
        var id = (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false))?.Id
            ?? throw new InvalidOperationException("The group has no key move state: Init it first.");
        var (report, written) = await ScanAndStoreAsync(store, group, direction, id, null, leader: false, cancellationToken).ConfigureAwait(false);
        if (!written)
        {
            throw new InvalidOperationException("The group's key move state changed during the dry run.");
        }

        return report;
    }

    public async Task<bool> RunBeforeStartAsync(StateStore store, string group, string id, LeaseFence fence, CancellationToken cancellationToken)
    {
        var (_, written) = await ScanAndStoreAsync(store, group, "fwd", id, fence, leader: true, cancellationToken).ConfigureAwait(false);
        return written;
    }

    private async Task<(DryRunReport Report, bool Written)> ScanAndStoreAsync(StateStore store, string group, string direction, string id, LeaseFence? fence, bool leader, CancellationToken cancellationToken)
    {
        var forward = direction == "fwd";
        var report = await createRunner(group, forward ? MoveSide.InPlace : MoveSide.Standard).RunAsync(stopOnFailedRead: leader, cancellationToken).ConfigureAwait(false);
        var leaderStateId = leader ? id : null;
        var stamp = forward ? new DryRunStamp(time.GetUtcNow(), report.EstimatedStandardBytes, report.Summary(), leaderStateId) : null;
        cancellationToken.ThrowIfCancellationRequested();
        var written = await store.StoreDryRunAsync(group, direction, id, stamp, report.Fields(), setup.Driver.DryRunMaxAge, fence).ConfigureAwait(false);
        if (leader && written)
        {
            KeyMoveTelemetry.RecordKeysTotal(group, report.Caches.Where(cache => cache.Key.Length > 0).ToDictionary(cache => cache.Key, cache => cache.Value.Counts.GetValueOrDefault(DryRunClasses.Movable), StringComparer.Ordinal));
        }

        return (report, written);
    }
}
