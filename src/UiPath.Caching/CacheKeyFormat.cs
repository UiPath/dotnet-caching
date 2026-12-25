namespace UiPath.Caching;

internal static class CacheKeyFormat
{
    private static readonly Func<string, CacheKey> Text = static key => key;
    private static readonly Func<int, CacheKey> Int32 = static key => key;
    private static readonly Func<long, CacheKey> Int64 = static key => key;
    private static readonly Func<Guid, CacheKey> Identifier = static key => key;

    /// <summary>The formatter that gives the key the implicit conversion to <see cref="CacheKey"/> gives; null for a type that has none.</summary>
    public static Func<TKey, CacheKey>? Default<TKey>() =>
        Text as Func<TKey, CacheKey>
        ?? Int32 as Func<TKey, CacheKey>
        ?? Int64 as Func<TKey, CacheKey>
        ?? Identifier as Func<TKey, CacheKey>;
}
