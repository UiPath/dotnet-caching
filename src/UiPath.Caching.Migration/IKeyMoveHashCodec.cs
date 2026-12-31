namespace UiPath.Caching.Migration;

/// <summary>Stored fields to values and back for one side of a hash cache: the in-place format for L, the policy's effective format for N. No type name is read from Redis.</summary>
internal interface IKeyMoveHashCodec<T>
    where T : class
{
    /// <summary>Whether the side stores a null field as an empty value, and an empty hash as its empty marker.</summary>
    bool CachesNulls { get; }

    /// <summary>Whether the side's hashes can hold the metadata of a write: false for a format with no field for it, such as the older in-place format, so a write that carries metadata is refused where this side is the one written.</summary>
    bool CarriesMetadata { get; }

    /// <summary>The fields the side's write stores for <paramref name="fields"/>; an in-place side stores user fields only. An empty list means the write stores no key.</summary>
    IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields(IDictionary<string, T?> fields, IDictionary<string, string?>? metadata);

    /// <summary>Encodes fields and hands the caller the format lease to hold through the write.</summary>
    IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields(IDictionary<string, T?> fields, IDictionary<string, string?>? metadata, out WriteLease lease)
    {
        lease = default;
        return EncodeFields(fields, metadata);
    }

    /// <summary>The stored bytes of one guard value, as the side's write stores that field. The field name is checked as a read checks it, so a legacy readable name that a write refuses is still a valid guard.</summary>
    KeyValuePair<string, byte[]> EncodeGuard(string field, T? value, out WriteLease lease)
    {
        var encoded = EncodeFields(new Dictionary<string, T?>(StringComparer.Ordinal) { [field] = value }, null, out lease);
        return encoded.FirstOrDefault(entry => entry.Key == field);
    }

    /// <summary>The metadata field as a write of a hash with fields stores it; null when that write stores none.</summary>
    byte[]? EncodeMetadata(IDictionary<string, string?> metadata) =>
        EncodeFields(new Dictionary<string, T?>(StringComparer.Ordinal) { ["f"] = null }, metadata).FirstOrDefault(static entry => entry.Key == KnownFieldNames.MetadataKey).Value;

    DecodedHash<T> DecodeFields(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, bool capped = true);
}
