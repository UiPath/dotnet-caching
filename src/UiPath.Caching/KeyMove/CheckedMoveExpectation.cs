using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The control identity and snapshots a checked string effect depends on. Null values represent absent keys.</summary>
internal readonly record struct CheckedMoveExpectation(string Id, RedisValue Fence, RedisValue Data, RedisValue Marker, long? Tokens = null, bool IdentityOnly = false, RedisValue[]? Members = null, bool Hash = false)
{
    /// <summary>An expectation that compares only the control identity, as a writer's effect does.</summary>
    internal static CheckedMoveExpectation Identity(string id) => new(id, RedisValue.Null, RedisValue.Null, RedisValue.Null, IdentityOnly: true);
}
