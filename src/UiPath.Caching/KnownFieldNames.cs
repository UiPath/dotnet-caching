using System.Text;

namespace UiPath.Caching;

internal static class KnownFieldNames
{
    /// <summary>Reserved hash field for user metadata and the cached-empty-dict marker.</summary>
    public const string MetadataKey = CacheEventPropertyNames.Metadata;

    public const string ExpirationKey = CacheEventPropertyNames.Expiration;

    /// <summary>The hash field that counts a hash's writes, and the event property that names the count a write reached.</summary>
    public const string VersionKey = CacheEventPropertyNames.Version;

    /// <summary>The reserved hash field that holds tag metadata.</summary>
    public const string TagsKey = "_tags_";

    /// <summary>Peer-update event property: the fields a write changed, each as the bytes Redis holds, in base64.</summary>
    public const string PeerFieldsKey = CacheEventPropertyNames.PeerFields;

    /// <summary>Peer-update event property: the write's expiry. Not <see cref="ExpirationKey"/>, which a node acts on by keeping its copy.</summary>
    public const string PeerExpirationKey = CacheEventPropertyNames.PeerExpiration;

    /// <summary>Peer-update event property: the write's metadata. Not <see cref="MetadataKey"/>, which a node acts on by keeping its copy.</summary>
    public const string PeerMetadataKey = CacheEventPropertyNames.PeerMetadata;

    /// <summary>Event property that says what made a change where the event's type does not; see <c>EventCause</c>. A node that does not know it goes by the type.</summary>
    public const string CauseKey = "_cause_";

    /// <summary>Property of an invalidated topic of which only the keys that start with it were removed. A node that does not know it takes every key.</summary>
    public const string PrefixKey = "_prefix_";

    /// <summary>The key a topic-wide event carries: it names no entry.</summary>
    public const string AllKeys = "*";

    /// <summary>How many fields <see cref="IsSystemField(string)"/> knows.</summary>
    public const int SystemFieldCount = 2;

    private static readonly byte[] TagsBytes = Encoding.UTF8.GetBytes(TagsKey);

    /// <summary>True for any <c>_word_</c> pattern (length &gt;= 3, starts and ends with <c>'_'</c>).</summary>
    public static bool IsReserved(string field) =>
        field is not null
        && field.Length >= 3
        && field[0] == '_'
        && field[^1] == '_';

    public static bool IsTags(RedisValue name) =>
        SameBytes(name, TagsBytes);

    public static bool HasTags(HashEntry[] entries)
    {
        for (var i = 0; i < entries.Length; i++)
        {
            if (IsTags(entries[i].Name))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>True for the actual system field names (kept in sync with the per-field read validation).</summary>
    public static bool IsSystemField(string field) =>
        field == MetadataKey || field == VersionKey;

    public static bool IsSystemField(ReadOnlySpan<byte> field) =>
        IsMetadata(field) || IsVersion(field);

    /// <summary>Compares the name's bytes in place, whatever the storage of the value Redis handed back, without making a string of it.</summary>
    public static bool IsSystemField(RedisValue name) =>
        IsMetadata(name) || IsVersion(name);

    public static bool IsMetadata(ReadOnlySpan<byte> field) =>
        field.SequenceEqual("_metadata_"u8);

    public static bool IsMetadata(RedisValue name) =>
        SameBytes(name, "_metadata_"u8);

    public static bool IsVersion(ReadOnlySpan<byte> field) =>
        field.SequenceEqual("_version_"u8);

    public static bool IsVersion(RedisValue name) =>
        SameBytes(name, "_version_"u8);

    private static bool SameBytes(RedisValue name, ReadOnlySpan<byte> expected)
    {
        if (name.GetByteCount() != expected.Length)
        {
            return false;
        }

        Span<byte> bytes = stackalloc byte[expected.Length];
        name.CopyTo(bytes);
        return bytes.SequenceEqual(expected);
    }
}
