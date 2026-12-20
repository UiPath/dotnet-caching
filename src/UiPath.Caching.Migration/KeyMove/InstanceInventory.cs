using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A primary inventory of one move database. Counts include SCAN repeats. Only the foreign source key listing is distinct.</summary>
internal sealed record InstanceInventory(long Movable, long Invalid, IReadOnlyList<string> ForeignSourceKeys, IReadOnlyDictionary<int, long> SlotKeys, IReadOnlyList<string> StateGroups)
{
    public ServerGeneration? Generation { get; init; }

    /// <summary>The data keys a library cache owns, which the move deletes from the source and never copies.</summary>
    public long Retired { get; init; }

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
}
