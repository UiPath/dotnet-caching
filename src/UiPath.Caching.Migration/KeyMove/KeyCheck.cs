namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a data key must still be at the moment a guarded delete removes it: of the Redis type its cache stores, and with a TTL when one is required. The server checks it in the same step as the delete.</summary>
internal readonly record struct KeyCheck(KeyMoveKind Kind, bool RequireExpiry)
{
    /// <summary>The name Redis gives the type.</summary>
    public string TypeName => Kind switch
    {
        KeyMoveKind.Hash => "hash",
        KeyMoveKind.Set => "set",
        _ => "string",
    };

    public RedisType Type => Kind switch
    {
        KeyMoveKind.Hash => RedisType.Hash,
        KeyMoveKind.Set => RedisType.Set,
        _ => RedisType.String,
    };
}
