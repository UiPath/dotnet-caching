namespace UiPath.Caching;

/// <summary>What <see cref="IByteHashCodecCache.DecodeFields{T}"/> made of the stored fields of a hash.</summary>
internal readonly record struct HashDecode<T>(SnapshotOutcome Outcome, IReadOnlyDictionary<string, T?> Values, IDictionary<string, string?>? Metadata, bool EmptyMarker, long Version, int Length)
{
    public static HashDecode<T> Unreadable(int length) => new(SnapshotOutcome.Unreadable, new Dictionary<string, T?>(), null, false, 0, length);
}
