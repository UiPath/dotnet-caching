using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Keys are "<side prefix><cache>:<name>" unless a test overrides their ownership.
internal sealed class FakeKeySpace(string standardPrefix, string inPlacePrefix) : IGroupKeySpace
{
    public Func<string, bool> Movable { get; set; } = key => key.Contains(":mv", StringComparison.Ordinal);

    public Func<string, bool>? InvalidDestination { get; set; }

    public Dictionary<string, TimeSpan> MaxTtl { get; } = [];

    public Dictionary<string, IReadOnlyList<string>> OwnersByKey { get; } = [];

    // A cache that is not listed stores strings.
    public Dictionary<string, KeyMoveKind> Kinds { get; } = [];

    // The caches that also claim a key as live data, by key; none unless a test says so.
    public Dictionary<string, string[]> InPlaceClaims { get; } = [];

    // Runs on every ownership question, which a scan asks once per key it finds.
    public Action<string>? OnOwnerOf { get; set; }

    // The caches each group lists; a group not listed has none.
    public Dictionary<string, IReadOnlyList<string>> CachesByGroup { get; } = [];

    // A group of set caches only: the key space lists no data pattern for it.
    public bool SetsOnly { get; set; }

    public string PrefixOf(MoveSide side) => side == MoveSide.Standard ? standardPrefix : inPlacePrefix;

    public IReadOnlyList<string> Patterns(string group, MoveSide side) => SetsOnly ? [] : [PrefixOf(side) + "*"];

    public IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side) => [$"{PrefixOf(side)}{cacheId}:*"];

    public bool ChecksVersions(string group) => false;

    public Task<VersionEvidence?> ReadVersionEvidenceAsync(string group, CancellationToken cancellationToken) => Task.FromResult<VersionEvidence?>(null);

    public IGroupKeySpace WithVersionEvidence(VersionEvidence evidence, bool confirmDead = false) => this;

    public bool HasMissingAnchor(string cacheId) => false;

    public KeyInspection Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null, bool includeUnversionedStandard = false) =>
        new(OwnersOf(group, side, key, kind), [], _ => new KeyMapping(null, InvalidDestination?.Invoke(key) != true, Movable(key)));

    public KeyInspection InspectForSweep(string group, string key) => Inspect(group, MoveSide.InPlace, key);

    public IReadOnlyList<string> ClaimantsOf(string standardKey) => OwnersOf(string.Empty, MoveSide.Standard, standardKey);

    public IReadOnlyList<string> InPlaceOwnersOf(string key, IReadOnlyList<string> standardOwners) => InPlaceClaims.TryGetValue(key, out var claimants) ? claimants : [];

    public IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null)
    {
        OnOwnerOf?.Invoke(key);
        if (OwnersByKey.TryGetValue(key, out var owners))
        {
            return owners;
        }

        var prefix = PrefixOf(side);
        if (!key.StartsWith(prefix, StringComparison.Ordinal))
        {
            return [];
        }

        var rest = key[prefix.Length..];
        var cut = rest.IndexOf(':', StringComparison.Ordinal);
        if (cut < 0)
        {
            return [];
        }

        var cache = rest[..cut];
        return kind is null || KindOf(group, cache) == kind ? [cache] : [];
    }

    public bool HasValidDestination(string group, MoveSide side, string cacheId, string key) => InvalidDestination?.Invoke(key) != true;

    public bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive) => Movable(key);

    public bool HoldsHashes(string group, MoveSide side, string pattern) => Kinds.ContainsValue(KeyMoveKind.Hash);

    public bool HoldsStrings(string group, MoveSide side, string pattern) => true;

    public IReadOnlyList<string> CacheIds(string group) => CachesByGroup.GetValueOrDefault(group) ?? [];

    public IReadOnlyList<string> AdditionalBlockerPatterns(string group, MoveSide source, IReadOnlyList<string> cacheIds, MoveSide scanSide) => [];

    public KeyMoveKind KindOf(string group, string cacheId) => Kinds.TryGetValue(cacheId, out var kind) ? kind : KeyMoveKind.String;

    public TimeSpan? MaxSourceTtl(string group, string cacheId) => MaxTtl.TryGetValue(cacheId, out var ttl) ? ttl : null;

    public TimeSpan MoveMinTtl(string group, string cacheId) => IGroupKeySpace.DefaultMoveMinTtl;
}
