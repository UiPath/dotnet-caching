using System.Text;

namespace UiPath.Caching.Redis;

public class PrefixRedisKeyStrategy : IRedisKeyStrategy
{
    private readonly KeyLayout _layout;

    public PrefixRedisKeyStrategy(string prefix, char separator)
        : this(prefix, separator, shardKey: false)
    {
    }

    private protected PrefixRedisKeyStrategy(string prefix, char separator, bool shardKey)
    {
        Prefix = Guard.NotNullOrWhiteSpace(prefix, nameof(prefix)).ToLowerInvariant();
        var composer = KeyComposer.Checked(separator, KeyPlacement.Prefix, shardKey);
        Separator = char.ToLowerInvariant(separator);
        KeyPrefix = Encoding.UTF8.GetBytes(composer.Affix(Prefix));
        _layout = new KeyLayout(Separator, KeyPlacement.Prefix, Prefix, composer.ShardKey);
    }

    /// <summary>The prefix layout of the keys this strategy builds. A subclass that overrides <see cref="GetRedisKey"/> must override this too, or report <see cref="KeyLayout.Opaque"/>: the inherited layout would describe keys it no longer builds.</summary>
    public virtual KeyLayout Layout => _layout;

    protected string Prefix { get; }

    protected char Separator { get; }

    /// <summary>Carried as the key's byte prefix, so the client writes it next to the name instead of the strategy concatenating a new string per key.</summary>
    private protected RedisKey KeyPrefix { get; }

    public virtual RedisKey GetRedisKey(CacheKey key) =>
        ((RedisKey)key.Name).Prepend(KeyPrefix);
}