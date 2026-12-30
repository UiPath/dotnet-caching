using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The close canary of an instance group: in the forward copied state, a pass over the source for owned keys of the group, which the copy left none of. A key found there was written after the copy, so the close waits; the pass counts only when no instance changed while it ran.</summary>
internal sealed class InstanceCanary(
    InstanceMoverSides sides,
    Func<string, IReadOnlyList<MoveScan>> scans,
    TimeProvider time,
    TimeSpan reuseFor,
    int count = 500,
    Func<string, Func<string, InstanceKeyOwnership>>? ownership = null,
    IInstanceAllowedKeyRecords? records = null)
{
    /// <summary>The alert of a pass that found keys written to the source after the copy.</summary>
    internal const string KeysFoundAlert = "canary_keys_found";

    private const string EndCursor = "0";

    private readonly ConcurrentDictionary<string, InstanceCanaryEvidence> _last = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> _told = new(StringComparer.Ordinal);

    /// <summary>Told the group, the code and the detail of a pass that found keys, at most once per <see cref="StageDriver.DirectAlertEvery"/> for a group; the detail names no key.</summary>
    internal Action<string, string, string>? Report { get; init; }

    /// <summary>The evidence of the last pass over the source for the state the gate binds; null outside the forward copied state or when an instance changed during the pass.</summary>
    public async Task<InstanceCanaryEvidence?> ReadAsync(string group, StateRecord bound, CancellationToken cancellationToken)
    {
        if (bound is not { State: KeyMoveStates.Copied, Direction: MoverPasses.Forward } state)
        {
            _last.TryRemove(group, out _);
            return null;
        }

        // The keys the start allowed come with the move; with no readable record the canary cannot tell which source keys the move leaves, so it gives no evidence.
        if (records is null || await records.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } allowed)
        {
            _last.TryRemove(group, out _);
            return null;
        }

        var (src, dst) = (sides.Changes.SourceCurrent, sides.Changes.DestinationCurrent);
        if (await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return null;
        }

        if (_last.TryGetValue(group, out var last) && last.StateIdentity == state.Identity && last.AllowedSignature == allowed.Signature && last.Generations == before && time.GetElapsedTime(last.CompletedTimestamp) < reuseFor)
        {
            return last;
        }

        var found = await CountAsync(group, allowed, cancellationToken).ConfigureAwait(false);
        if (src != sides.Changes.SourceCurrent || dst != sides.Changes.DestinationCurrent || await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) != before)
        {
            return null;
        }

        var residue = state.CacheIds.Distinct(StringComparer.Ordinal).ToDictionary(id => id, _ => 0L, StringComparer.Ordinal);
        var evidence = new InstanceCanaryEvidence(group, state.Identity, allowed.Signature, new DrainReport(found == 0, residue, found), before, time.GetUtcNow(), time.GetTimestamp());
        _last[group] = evidence;
        if (found > 0 && (!_told.TryGetValue(group, out var told) || time.GetElapsedTime(told) >= StageDriver.DirectAlertEvery))
        {
            _told[group] = time.GetTimestamp();
            Report?.Invoke(group, KeysFoundAlert, $"{SideCapabilities.Label(RecordSide.Src)}: up to {found} keys were written after the copy");
        }

        return evidence;
    }

    private async Task<long> CountAsync(string group, InstanceAllowedKeys allowed, CancellationToken cancellationToken)
    {
        var view = sides.View(RecordSide.Src);
        var ownershipOf = ownership?.Invoke(group);
        long found = 0;
        foreach (var primary in await sides.Primaries(RecordSide.Src, cancellationToken).ConfigureAwait(false))
        {
            foreach (var scan in scans(group))
            {
                var cursor = EndCursor;
                do
                {
                    var page = await view.ScanPageAsync(primary, scan, cursor, count, cancellationToken).ConfigureAwait(false);
                    found += page.Keys.Count(key => view.TryGetOwnedLogicalKey(key, out var logical) && ownershipOf?.Invoke(logical) != InstanceKeyOwnership.Foreign && !allowed.Covers(sides, RecordSide.Src, key, logical));
                    cursor = page.Cursor;
                }
                while (cursor != EndCursor);
            }
        }

        return found;
    }
}
