namespace UiPath.Caching;

/// <summary>
/// The miss of a read of the inner tier that has not answered within <see cref="CachePolicy.FailSafeDistributedReadTimeout"/>: the caller generates
/// without it while the read runs on. It holds nothing, so every caller that stops waiting shares the one entry of <typeparamref name="T"/>.
/// </summary>
internal sealed class UnansweredRead<T> : ICacheEntry<T?>
{
    public static readonly UnansweredRead<T> Instance = new();

    private UnansweredRead()
    {
    }

    public DateTimeOffset Expiration => DateTimeOffset.MinValue;

    public IDictionary<string, string?>? Metadata => null;

    public T? Value => default;

    object? ICacheEntry.Value => null;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) => this;
}
