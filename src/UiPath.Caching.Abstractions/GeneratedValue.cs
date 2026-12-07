namespace UiPath.Caching;

/// <summary>What a generator returns when the value knows its own lifetime; a null <paramref name="Expiration"/> leaves it to the policy.</summary>
public readonly record struct GeneratedValue<T>(T? Value, DateTimeOffset? Expiration = null)
{
    /// <summary>The value is cached but not kept for <see cref="CachePolicy.FailSafeEnabled"/>, and the value kept for the key before is dropped: for a negative result or a placeholder that must not outlive its own expiration.</summary>
    public bool SkipFailSafe { get; init; }

    /// <summary>Where the value is kept: <see cref="GeneratedStorage.Both"/> (default), <see cref="GeneratedStorage.MemoryOnly"/> for this node's local tier with no distributed write and no peer event, or <see cref="GeneratedStorage.None"/>. The value fail-safe kept for the key stays unless <see cref="SkipFailSafe"/> is set, which also removes the expired copy the distributed tier may still hold, when the policy of the call that ran the generator keeps expired copies there (<c>FailSafeEnabled</c> and <c>FailSafeDistributedEnabled</c>); a caller that reads the key under another policy has that guarantee only. Honored by the <c>InMemory</c>, <c>InMemoryRedis</c> and <c>Redis</c> providers and by the key move router; the Redis provider has no local tier, so it keeps only <see cref="GeneratedStorage.Both"/>. A value the enum does not define throws <see cref="ArgumentOutOfRangeException"/>.</summary>
    public GeneratedStorage Storage { get; init; }
}
