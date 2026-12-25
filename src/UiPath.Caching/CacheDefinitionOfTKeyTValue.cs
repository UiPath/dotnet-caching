namespace UiPath.Caching;

/// <inheritdoc cref="CacheDefinition"/>
public sealed class CacheDefinition<TKey, TValue> : CacheDefinition
{
    private readonly Func<CacheKey, CacheKey> _cacheKey;
    private readonly Func<TKey, CacheKey> _keyFormat;
    private readonly Func<ICacheFactory, CacheDefinition<TKey, TValue>, ICache<TKey, TValue>> _open;

    internal CacheDefinition(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy, Func<TKey, CacheKey> keyFormat)
        : base(name, provider, keys, policy, StoredType(typeof(TValue)))
    {
        _keyFormat = keyFormat;
        _cacheKey = typeof(ICacheKeyStrategy)
            .GetMethod(nameof(ICacheKeyStrategy.GetCacheKey))!
            .MakeGenericMethod(ValueType)
            .CreateDelegate<Func<CacheKey, CacheKey>>(keys);
        _open = typeof(TypedKeyCache<,,,>)
            .MakeGenericType(typeof(TKey), typeof(TValue), ValueType, ConverterType())
            .GetMethod(nameof(TypedKeyCache<,,,>.Open))!
            .CreateDelegate<Func<ICacheFactory, CacheDefinition<TKey, TValue>, ICache<TKey, TValue>>>();
    }

    /// <summary>The type of the keys of the cache.</summary>
    public Type KeyType => typeof(TKey);

    internal CacheKey Format(TKey key)
    {
        // Not ThrowIfNull, which boxes a struct key until the call is optimized.
        if (key is null)
        {
            throw new ArgumentNullException(nameof(key));
        }

        return _keyFormat(key);
    }

    internal ICache<TKey, TValue> Open(ICacheFactory factory) => _open(factory, this);

    internal override CacheKey GetCacheKey(CacheKey key) => _cacheKey(key);

    private static Type StoredType(Type type) =>
        NotCacheableException.IsCacheable(type) ? type : typeof(Nullable<>).MakeGenericType(type);

    private Type ConverterType()
    {
        if (typeof(TValue) == typeof(ReadOnlyMemory<byte>))
        {
            return typeof(BytesValue);
        }

        return ValueType == typeof(TValue)
            ? typeof(SameValue<TValue>)
            : typeof(NullableValue<>).MakeGenericType(typeof(TValue));
    }
}
