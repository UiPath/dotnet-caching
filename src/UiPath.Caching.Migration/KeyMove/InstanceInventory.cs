using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A primary inventory of one move database. Counts include SCAN repeats. Only the foreign source key listing is distinct.</summary>
internal sealed record InstanceInventory(long Movable, long Invalid, IReadOnlyList<string> ForeignSourceKeys, IReadOnlyList<string> StateGroups)
{
    public ServerGeneration? Generation { get; init; }

    public long Sets { get; init; }

    public long Streams { get; init; }

    /// <summary>The owned data keys that are hashes, per owning cache.</summary>
    public IReadOnlyDictionary<string, long> HashKeys { get; init; } = new Dictionary<string, long>();

    /// <summary>The owned hash keys with more fields than the reader's cap, per owning cache.</summary>
    public IReadOnlyDictionary<string, long> HashTooLarge { get; init; } = new Dictionary<string, long>();

    public long TransferRecords { get; init; }

    /// <summary>The durability probe keys, of any group, among the control and transfer records.</summary>
    public long DurabilityProbes { get; init; }

    // Counts the subset whose exact logical keys were supplied for this destination move.
    public long ReceivingStreams { get; init; }

    public long DrainKeys => Sets + Streams;

    public IReadOnlyDictionary<string, long> SlotControlsByGroup { get; init; } = new Dictionary<string, long>();

    public IReadOnlyDictionary<string, long> AdmissionControlsByGroup { get; init; } = new Dictionary<string, long>();

    /// <summary>The streams that the caches of one group alone use, per group, among <see cref="Streams"/>.</summary>
    public IReadOnlyDictionary<string, long> StreamsByGroup { get; init; } = new Dictionary<string, long>();

    /// <summary>The set keys that one set cache owns, per group, less those of <see cref="InvalidSetsByGroup"/>; one outside the library prefix is among the foreign keys.</summary>
    public IReadOnlyDictionary<string, long> SetsByGroup { get; init; } = new Dictionary<string, long>();

    /// <summary>The same for the set keys among <see cref="Invalid"/>: a layout that leads with the affix has the standard sets under the library prefix, where a type no data cache stores is invalid.</summary>
    public IReadOnlyDictionary<string, long> InvalidSetsByGroup { get; init; } = new Dictionary<string, long>();

    /// <summary>The records of a group's witness checkpoint on a destination, among the control and transfer records.</summary>
    public IReadOnlyDictionary<string, long> CheckpointsByGroup { get; init; } = new Dictionary<string, long>();

    public long SlotControls => Classes.GetValueOrDefault(InstanceKeyClass.SlotControl);

    public IReadOnlyDictionary<string, long> Residue { get; init; } = new Dictionary<string, long>();

    public IReadOnlyDictionary<InstanceKeyClass, long> Classes { get; init; } = new Dictionary<InstanceKeyClass, long>();

    public IReadOnlyDictionary<RedisType, long> RedisTypes { get; init; } = new Dictionary<RedisType, long>();

    /// <summary>False when no listing was read, so an empty <see cref="ForeignSourceKeys"/> says nothing.</summary>
    public bool ForeignSourceKeysCollected { get; init; }

    /// <summary>When the gate's scan finished; null when it is not known.</summary>
    public DateTimeOffset? ScannedAt { get; init; }

    public string? ForeignSourceKeyListingSha256 => ForeignSourceKeysCollected ? HashForeignSourceKeyListing(ForeignSourceKeys) : null;

    /// <summary>The in-place keys of registered caches the source inventory found and left out of <see cref="Invalid"/> and <see cref="ForeignSourceKeys"/>; always empty for a destination.</summary>
    public InstanceLeftovers InPlaceLeftovers { get; init; } = InstanceLeftovers.None;

    /// <summary>The keys under the data affix that no cache claims and no scan of the move can select, which the source inventory found and left out of <see cref="Invalid"/>; always empty for a destination.</summary>
    public InstanceLeftovers UnclaimedLeftovers { get; init; } = InstanceLeftovers.None;

    /// <summary>The accepted foreign keys the source inventory found and left out of <see cref="ForeignSourceKeys"/>; always empty for a destination.</summary>
    public InstanceLeftovers ForeignLeftovers { get; init; } = InstanceLeftovers.None;

    /// <summary>The distinct owned data keys, counted only when a percent cap asks for them; <see cref="Movable"/> counts SCAN repeats. Null when it was not counted.</summary>
    public long? DistinctMovable { get; init; }

    /// <summary>The base of the percent cap: the distinct owned data keys when they were counted, so a key a SCAN returns twice does not raise the cap, and the movable count otherwise.</summary>
    public long CapBase => DistinctMovable ?? Movable;

    public static string HashForeignSourceKeyListing(IEnumerable<string> physicalHexKeys)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var key in physicalHexKeys.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            hash.AppendData(Encoding.ASCII.GetBytes(key));
            hash.AppendData("\n"u8);
        }

        return Convert.ToHexString(hash.GetHashAndReset());
    }

    /// <summary>This inventory as it read before leftovers had a class of their own: each leftover key counted as invalid, or as foreign when it was outside the data affix. A gate reads the source without the class when no cap tolerates leftovers, so this folds back an inventory that was read with it.</summary>
    public InstanceInventory WithLeftoversAsBefore() => WithInPlaceLeftoversAsBefore().WithUnclaimedLeftoversAsBefore().WithForeignLeftoversAsBefore();

    /// <summary>This inventory with the in-place leftovers read as they were before the class existed; the unclaimed ones stay as they are.</summary>
    public InstanceInventory WithInPlaceLeftoversAsBefore()
    {
        if (InPlaceLeftovers.Count == 0)
        {
            return this;
        }

        return this with { Invalid = Invalid + InPlaceLeftovers.InvalidKeys.Count + InPlaceLeftovers.Unlisted, ForeignSourceKeys = ForeignSourceKeysWith(InPlaceLeftovers.ForeignKeys) };
    }

    /// <summary>This inventory with the accepted foreign keys listed as the foreign keys they were before the class existed.</summary>
    public InstanceInventory WithForeignLeftoversAsBefore()
    {
        if (ForeignLeftovers.Count == 0)
        {
            return this;
        }

        // A key past the listing budget has no name to list, so it counts as invalid and no approval passes over it.
        return this with { Invalid = Invalid + ForeignLeftovers.Unlisted, ForeignSourceKeys = ForeignSourceKeysWith(ForeignLeftovers.Keys) };
    }

    /// <summary>This inventory with the unclaimed leftovers counted as the invalid keys they were before the class existed; the in-place ones stay as they are.</summary>
    public InstanceInventory WithUnclaimedLeftoversAsBefore() =>
        UnclaimedLeftovers.Count == 0 ? this : this with { Invalid = Invalid + UnclaimedLeftovers.Count };

    // A listing that was never read stays empty, so no key appears in it.
    private IReadOnlyList<string> ForeignSourceKeysWith(IEnumerable<string> keys) =>
        ForeignSourceKeysCollected ? [.. ForeignSourceKeys.Concat(keys).Order(StringComparer.Ordinal)] : ForeignSourceKeys;
}
