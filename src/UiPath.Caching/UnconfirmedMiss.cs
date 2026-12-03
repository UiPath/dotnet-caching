namespace UiPath.Caching;

/// <summary>The one <see cref="IUnconfirmedMiss"/> entry of <typeparamref name="T"/>: it holds nothing, so every failed read shares it.</summary>
internal sealed class UnconfirmedMiss<T> : ICacheEntry<T?>, IUnconfirmedMiss
{
    public static readonly UnconfirmedMiss<T> Instance = new();

    private UnconfirmedMiss()
    {
    }

    public DateTimeOffset Expiration => DateTimeOffset.MinValue;

    public IDictionary<string, string?>? Metadata => null;

    public T? Value => default;

    object? ICacheEntry.Value => null;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) => this;
}
