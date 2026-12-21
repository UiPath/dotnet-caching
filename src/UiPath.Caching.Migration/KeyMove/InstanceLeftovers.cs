namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The distinct in-place keys of registered caches that a source inventory found and no scan of the move can select, as hexadecimal physical names. The names are never logged; the report carries counts and the digest.</summary>
/// <param name="Keys">Every leftover key, sorted and distinct.</param>
/// <param name="InvalidKeys">The leftover keys that sit under the data affix, which the inventory counted as invalid before the class existed; the other keys were foreign.</param>
/// <param name="PerCache">The distinct leftover keys of each cache.</param>
internal sealed record InstanceLeftovers(IReadOnlyList<string> Keys, IReadOnlyList<string> InvalidKeys, IReadOnlyDictionary<string, long> PerCache)
{
    public static InstanceLeftovers None { get; } = new([], [], new Dictionary<string, long>());

    /// <summary>The leftover keys that have no expiry; a key whose hash has field expiries and no key expiry counts as having none.</summary>
    public IReadOnlyList<string> NoTtlKeys { get; init; } = [];

    public long Count => Keys.Count;

    public long NoTtl => NoTtlKeys.Count;

    /// <summary>The leftover keys the inventory counted as foreign before the class existed.</summary>
    public IEnumerable<string> ForeignKeys => Keys.Except(InvalidKeys, StringComparer.Ordinal);

    /// <summary>The digest of the listing, computed as the digest of the foreign source key listing is.</summary>
    public string Digest => InstanceInventory.HashForeignSourceKeyListing(Keys);
}
