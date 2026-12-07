using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The control identity and snapshots a checked string effect depends on. Null values represent absent keys.</summary>
/// <param name="Tokens">The size the token set must still have, so an effect that left the value as it was still refuses this one; null compares no size.</param>
/// <param name="Members">The members the token set must still have, with <paramref name="Tokens"/> as its size, so a set that lost a token and gained another still refuses; null compares none.</param>
/// <param name="IdentityOnly">Compares the control identity alone, not the fence, value or marker: an application write wins over any copy.</param>
internal readonly record struct CheckedMoveExpectation(string Id, RedisValue Fence, RedisValue Data, RedisValue Marker, long? Tokens = null, bool IdentityOnly = false, RedisValue[]? Members = null)
{
    /// <summary>An expectation that compares only the control identity, as a writer's effect does.</summary>
    internal static CheckedMoveExpectation Identity(string id) => new(id, RedisValue.Null, RedisValue.Null, RedisValue.Null, IdentityOnly: true);
}
