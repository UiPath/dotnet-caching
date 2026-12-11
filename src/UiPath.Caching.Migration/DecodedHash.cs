namespace UiPath.Caching.Migration;

/// <summary>What a hash codec makes of the stored fields of one side.</summary>
internal readonly record struct DecodedHash<T>(DecodeClass Class, IReadOnlyDictionary<string, T?> Fields, IDictionary<string, string?>? Metadata, long Version, int Length, long Bytes)
    where T : class
{
    public static DecodedHash<T> Of(DecodeClass decodeClass, int length, long bytes = 0) =>
        new(decodeClass, new Dictionary<string, T?>(), null, 0, length, bytes);
}
