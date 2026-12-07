namespace UiPath.Caching.Tests.Fakes;

/// <summary>An entry factory that makes the entry of a value and throws when asked for the miss entry, which carries the lowest expiration.</summary>
internal sealed class NoMissEntryFactory : ICacheEntryFactory
{
    public const string Message = "This factory makes no miss entry.";

    private readonly CacheEntryFactory _inner = new();
    private int _missesAsked;

    public int MissesAsked => Volatile.Read(ref _missesAsked);

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
    {
        if (expiration == DateTimeOffset.MinValue)
        {
            Interlocked.Increment(ref _missesAsked);
            throw new InvalidOperationException(Message);
        }

        return _inner.Create(value, expiration, properties);
    }
}
