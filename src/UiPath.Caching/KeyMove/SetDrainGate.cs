using System.Collections.Concurrent;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The drained side of a group's set caches: what it still holds, read from the masters, and its approved discard through SDELD.</summary>
/// <remarks>Within one identity the drained side only shrinks, so a residue is reused for <see cref="ReuseFor"/>, then recounted on its own keys; only an empty recount scans the masters again.</remarks>
/// <param name="control">The database under the connector prefix, where the set keys and control records are.</param>
/// <param name="sidesOnInstances">The two sides are two instances, so a cache whose key is the same on both still has an old side to drain.</param>
internal sealed class SetDrainGate(MasterScanner scanner, IDatabase control, MoveScripts scripts, MoveKeyNames names, IReadOnlyList<KeyMoveCache> caches, TimeProvider time, bool sidesOnInstances = false) : ISetDrain
{
    public static readonly TimeSpan ReuseFor = TimeSpan.FromSeconds(30);

    private const int Batch = 256;

    private readonly ConcurrentDictionary<(string Group, string Side, string StateId), (long At, SetResidue Residue)> _recent = new();

    /// <summary>The side a step out of <paramref name="state"/> leaves behind: the old side at X5, the new side at X6 and X10; null elsewhere.</summary>
    public static string? DrainedSide(StateRecord state) => (state.State, state.Direction) switch
    {
        (KeyMoveStates.Copied, MoverPasses.Forward) => DrainSides.Old,
        (KeyMoveStates.Copied, _) => DrainSides.New,
        (KeyMoveStates.Preparing or KeyMoveStates.Switching, MoverPasses.Forward) => DrainSides.New,
        _ => null,
    };

    public bool Holds(string group) => SetCaches(group).Length > 0;

    public async Task<SetResidue> ResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken)
    {
        var sets = SetCaches(group);
        if (sets.Length == 0)
        {
            return SetResidue.None;
        }

        var key = (group, side, stateId);
        if (_recent.TryGetValue(key, out var held) && time.GetElapsedTime(held.At) < ReuseFor)
        {
            return held.Residue;
        }

        foreach (var old in _recent.Keys.Where(k => k.Group == group && k.StateId != stateId))
        {
            _recent.TryRemove(old, out _);
        }

        var at = time.GetTimestamp();
        var residue = held.Residue is { IsEmpty: false } known ? await RecountAsync(known).ConfigureAwait(false) : SetResidue.None;
        if (residue.IsEmpty)
        {
            var patterns = sets.Select(c => side == DrainSides.Old ? c.InPlacePattern : c.StandardPattern).Distinct(StringComparer.Ordinal).ToArray();
            residue = await scanner.RunAsync(patterns, keys => ReadAsync(keys, sets, side), cancellationToken).ConfigureAwait(false);
        }

        _recent[key] = (at, residue);
        return residue;
    }

    /// <summary>Deletes each set of <paramref name="approved"/> through SDELD, which refuses a set whose member count changed.</summary>
    /// <returns>The sets deleted, and whether a set's count changed, which voids the approval.</returns>
    public async Task<(int Deleted, bool Void)> DiscardAsync(string group, StateRecord state, string side, SetResidue approved)
    {
        _recent.TryRemove((group, side, state.Id), out _);
        var deleted = 0;
        var isVoid = false;
        foreach (var chunk in approved.Sets.Chunk(Batch))
        {
            var codes = await Task.WhenAll(chunk.Select(s => scripts.SetDiscardAsync(s.Key, names.ControlFor(group, s.Key), state.Id, side, s.Members))).ConfigureAwait(false);
            deleted += codes.Count(c => c == 1);
            isVoid |= codes.Contains(MoveScripts.DrainCountChanged);
        }

        return (deleted, isVoid);
    }

    private static bool Owns(KeyMoveCache cache, string side, string key) => side == DrainSides.Old
        ? cache.ParseInPlace(key) is not null && cache.OwnsInPlace?.Invoke(key) != false
        : cache.ParseStandard(key) is not null && cache.OwnsStandard?.Invoke(key) != false;

    // A cache that already keys the new side has no old side: its live sets are never counted, so a discard can never reach them.
    private KeyMoveCache[] SetCaches(string group) => [.. caches.Where(c => c.Group == group && c.Kind == KeyMoveKind.Set && (sidesOnInstances || !c.KeysOnNewSide))];

    private async Task<SetResidue> RecountAsync(SetResidue known)
    {
        var found = new List<(string Key, long Members)>();
        foreach (var chunk in known.Sets.Chunk(Batch))
        {
            await CountAsync([.. chunk.Select(s => s.Key)], found).ConfigureAwait(false);
        }

        return new SetResidue(found);
    }

    private async Task<SetResidue> ReadAsync(IAsyncEnumerable<string> keys, KeyMoveCache[] sets, string side)
    {
        var found = new List<(string Key, long Members)>();
        var batch = new List<string>(Batch);
        await foreach (var key in keys.ConfigureAwait(false))
        {
            if (sets.Any(c => Owns(c, side, key)))
            {
                batch.Add(key);
            }

            if (batch.Count == Batch)
            {
                await CountAsync(batch, found).ConfigureAwait(false);
                batch.Clear();
            }
        }

        await CountAsync(batch, found).ConfigureAwait(false);
        return new SetResidue(found);
    }

    // A key of another type under the pattern is not a set of the cache; a set that vanished between the reads holds nothing.
    private async Task CountAsync(List<string> keys, List<(string Key, long Members)> found)
    {
        if (keys.Count == 0)
        {
            return;
        }

        var types = await Task.WhenAll(keys.Select(k => control.KeyTypeAsync(k, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var setKeys = keys.Where((_, n) => types[n] == RedisType.Set).ToArray();
        var counts = await Task.WhenAll(setKeys.Select(k => control.SetLengthAsync(k, CommandFlags.DemandMaster))).ConfigureAwait(false);
        found.AddRange(setKeys.Zip(counts).Where(s => s.Second > 0));
    }
}
