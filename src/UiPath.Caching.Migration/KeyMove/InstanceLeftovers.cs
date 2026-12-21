namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The distinct leftover keys of one kind, in-place keys of registered caches or unclaimed keys under the data affix, that a source inventory found and no scan of the move can select, as hexadecimal physical names. The names are never logged; the report carries counts and the digest.</summary>
/// <param name="Keys">The leftover keys the listing kept, sorted and distinct; all of them unless <see cref="Unlisted"/> says some were past the budget, and then the digest covers these only.</param>
/// <param name="InvalidKeys">The leftover keys that sit under the data affix, which the inventory counted as invalid before the class existed; the other keys were foreign.</param>
/// <param name="PerCache">The distinct leftover keys of each cache.</param>
internal sealed record InstanceLeftovers(IReadOnlyList<string> Keys, IReadOnlyList<string> InvalidKeys, IReadOnlyDictionary<string, long> PerCache)
{
    /// <summary>The cache name of a leftover no cache owns.</summary>
    public const string NoOwner = "";

    public static InstanceLeftovers None { get; } = new([], [], new Dictionary<string, long>());

    /// <summary>The leftover keys that have no expiry; a key whose hash has field expiries and no key expiry counts as having none.</summary>
    public IReadOnlyList<string> NoTtlKeys { get; init; } = [];

    /// <summary>The distinct leftover keys past the listing budget: counted, with their expiry, but not kept by name.</summary>
    public long Unlisted { get; init; }

    /// <summary>The unlisted keys that have no expiry.</summary>
    public long UnlistedNoTtl { get; init; }

    /// <summary>The smallest leftover names, in the order of their bytes, up to <see cref="InstanceLeftoverListing.SmallestKept"/>: kept apart from the listing, so a SCAN order that put smaller names past the budget does not hide them. Null when the read was not asked to sample names.</summary>
    public IReadOnlyList<string>? Smallest { get; init; }

    /// <summary>Whether a name was too long to be sampled, so the start report may lack it.</summary>
    public bool NamesSkipped { get; init; }

    public long Count => Keys.Count + Unlisted;

    public long NoTtl => NoTtlKeys.Count + UnlistedNoTtl;

    /// <summary>The leftover keys the inventory counted as foreign before the class existed.</summary>
    public IEnumerable<string> ForeignKeys => Keys.Except(InvalidKeys, StringComparer.Ordinal);

    /// <summary>The digest of the listing, computed as the digest of the foreign source key listing is.</summary>
    public string Digest => InstanceInventory.HashForeignSourceKeyListing(Keys);
}
