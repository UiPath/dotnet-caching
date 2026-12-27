namespace UiPath.Caching;

/// <summary>What a batch read answers for one key: a type parameter, so the read builds its answer with no second array and no dispatch.</summary>
internal interface IValueShape<in T, out TItem>
{
    static abstract TItem Of(CacheKey key, T? value);
}
