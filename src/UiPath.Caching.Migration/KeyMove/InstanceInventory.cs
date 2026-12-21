using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A primary inventory of one move database. Counts include SCAN repeats. Only the foreign source key listing is distinct.</summary>
internal sealed record InstanceInventory(long Movable, long Invalid, IReadOnlyList<string> ForeignSourceKeys, IReadOnlyDictionary<int, long> SlotKeys, IReadOnlyList<string> StateGroups)
{
    public ServerGeneration? Generation { get; init; }

    public long Sets { get; init; }

    public long Streams { get; init; }

    /// <summary>The owned data keys that are hashes, per owning cache.</summary>
    public IReadOnlyDictionary<string, long> HashKeys { get; init; } = new Dictionary<string, long>();

    /// <summary>The owned hash keys with more fields than the reader's cap, per owning cache.</summary>
    public IReadOnlyDictionary<string, long> HashTooLarge { get; init; } = new Dictionary<string, long>();

    public long TransferRecords { get; init; }

    // Counts the subset whose exact logical keys were supplied for this destination move.
    public long ReceivingStreams { get; init; }

    public long DrainKeys => Sets + Streams;

    public IReadOnlyDictionary<string, long> SlotControlsByGroup { get; init; } = new Dictionary<string, long>();

    public IReadOnlyDictionary<string, long> AdmissionControlsByGroup { get; init; } = new Dictionary<string, long>();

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

    /// <summary>Whether the foreign keys and the leftovers that read as foreign when no cap tolerates them fit one listing budget together. Each side was read within the budget alone, and each distinct key is charged as the foreign listing charges it.</summary>
    public bool LeftoversFoldWithin(long listingMaxBytes)
    {
        if (!ForeignSourceKeysCollected || InPlaceLeftovers.Count == 0)
        {
            return true;
        }

        // A listing that dropped names past its own budget cannot be folded into the foreign listing.
        if (InPlaceLeftovers.Unlisted > 0)
        {
            return false;
        }

        long used = 0;
        foreach (var key in ForeignSourceKeys.Concat(InPlaceLeftovers.ForeignKeys).Distinct(StringComparer.Ordinal))
        {
            used += InstanceForeignSourceKeyListing.EntryBytes(key.Length / 2);
            if (used > listingMaxBytes)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>This inventory as it read before leftovers had a class of their own: each leftover key counted as invalid, or as foreign when it was outside the data affix. A cap of zero tolerates nothing, so the gates read it so.</summary>
    public InstanceInventory WithLeftoversAsBefore()
    {
        if (InPlaceLeftovers.Count == 0)
        {
            return this;
        }

        var foreign = ForeignSourceKeys;
        if (ForeignSourceKeysCollected)
        {
            foreign = [.. foreign.Concat(InPlaceLeftovers.ForeignKeys).Order(StringComparer.Ordinal)];
        }

        return this with { Invalid = Invalid + InPlaceLeftovers.InvalidKeys.Count + InPlaceLeftovers.Unlisted, ForeignSourceKeys = foreign };
    }
}
