using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The close canary of an instance group: in the forward copied state, a pass over the source for owned keys of the group, which the copy left none
/// of. A key found there was written after the copy, so the close waits. The pass counts only when no instance changed while it ran.
/// </summary>
/// <remarks>A completed pass is reused for <paramref name="reuseFor"/> while the identity and the generations stay, since the gate reads it on every authorization.</remarks>
/// <param name="reuseFor">Shorter than the gate's advert freshness, so reused evidence is never expired at the gate.</param>
/// <param name="ownership">The key ownership of a group, as its mover sees it: a key only other groups own is not counted.</param>
internal sealed class InstanceCanary(
    InstanceMoverSides sides,
    Func<string, IReadOnlyList<MoveScan>> scans,
    Func<string, CancellationToken, Task<StateRecord?>> readState,
    TimeProvider time,
    TimeSpan reuseFor,
    int count = 500,
    Func<string, Func<string, InstanceKeyOwnership>>? ownership = null)
{
    private const string EndCursor = "0";

    private readonly ConcurrentDictionary<string, InstanceCanaryEvidence> _last = new(StringComparer.Ordinal);

    /// <summary>The evidence of the last pass over the source; null outside the forward copied state or when an instance changed during the pass.</summary>
    public async Task<InstanceCanaryEvidence?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        if (await readState(group, cancellationToken).ConfigureAwait(false) is not { State: KeyMoveStates.Copied, Direction: MoverPasses.Forward } state)
        {
            _last.TryRemove(group, out _);
            return null;
        }

        var (src, dst) = (sides.Changes.SourceCurrent, sides.Changes.DestinationCurrent);
        if (await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return null;
        }

        if (_last.TryGetValue(group, out var last) && last.StateIdentity == state.Identity && last.Generations == before && time.GetElapsedTime(last.CompletedTimestamp) < reuseFor)
        {
            return last;
        }

        var found = await CountAsync(group, cancellationToken).ConfigureAwait(false);
        if (src != sides.Changes.SourceCurrent || dst != sides.Changes.DestinationCurrent || await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) != before)
        {
            return null;
        }

        var residue = state.CacheIds.Distinct(StringComparer.Ordinal).ToDictionary(id => id, _ => 0L, StringComparer.Ordinal);
        var evidence = new InstanceCanaryEvidence(group, state.Identity, new DrainReport(found == 0, residue, found), before, time.GetUtcNow(), time.GetTimestamp());
        _last[group] = evidence;
        return evidence;
    }

    private async Task<long> CountAsync(string group, CancellationToken cancellationToken)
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
                    found += page.Keys.Count(key => view.TryGetOwnedLogicalKey(key, out var logical) && ownershipOf?.Invoke(logical) != InstanceKeyOwnership.Foreign);
                    cursor = page.Cursor;
                }
                while (cursor != EndCursor);
            }
        }

        return found;
    }
}
