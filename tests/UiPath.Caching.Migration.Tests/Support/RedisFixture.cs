using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

public sealed class RedisFixture : IAsyncLifetime
{
    // Bound the PTTL sample with server time on the primary that owns the key.
    private const string RemainingExpiryScript = """
        local before = redis.call('TIME')
        local ttl = redis.call('PTTL', KEYS[1])
        local after = redis.call('TIME')
        return {before[1], before[2], after[1], after[2], ttl}
        """;

    public bool Enabled { get; private set; }

    public string ConnectionString { get; private set; } = string.Empty;

    internal bool SupportsAbsoluteExpiry { get; private set; }

    public async ValueTask InitializeAsync()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("RUN_REDIS_INTEGRATION_TESTS"), "1", StringComparison.Ordinal))
        {
            var connectionString = Environment.GetEnvironmentVariable("REDIS_CONNECTION_STRING");
            ConnectionString = string.IsNullOrWhiteSpace(connectionString) ? "127.0.0.1:6379" : connectionString;
            Enabled = true;
            await using var redis = await ConnectionMultiplexer.ConnectAsync(ConnectionString);
            SupportsAbsoluteExpiry = SupportsAbsoluteExpiryOn(redis);
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    internal static Version GetPrimaryVersion(IConnectionMultiplexer redis) =>
        redis.GetServers().Where(server => !server.IsReplica).Min(server => server.Version) ?? new Version(7, 0);

    internal static async Task<(DateTime Earliest, DateTime Latest)?> ReadExpiryAsync(IDatabase database, RedisKey key, CancellationToken token)
    {
        if (SupportsAbsoluteExpiryOn(database.Multiplexer))
        {
            var deadline = await database.KeyExpireTimeAsync(key, CommandFlags.DemandMaster).WaitAsync(token);
            return deadline is { } exact ? (exact, exact) : null;
        }

        var (before, after, ttl) = await ReadRemainingExpiryAsync(database, key, token);
        return ttl is { } remaining ? (before.Add(remaining).UtcDateTime, after.Add(remaining).UtcDateTime) : null;
    }

    /// <summary>Asserts that the key exists and that its TTL is the life <paramref name="deadline"/> had when the library wrote it at <paramref name="writtenAt"/> on its own clock, within a second, or that it is persistent. The TTL counts down on the server while the test goes on, so it may also be lower by the time passed on the server since <paramref name="since"/>, the server time the test read right before the write that set the TTL. The library sends the time left on its own clock, so the server's clock does not enter it; a source that sends an instant is checked with <see cref="AssertExpiryAsync"/>.</summary>
    internal static async Task AssertLifeLeftAsync(IDatabase database, RedisKey key, DateTimeOffset deadline, DateTimeOffset writtenAt, DateTimeOffset since)
    {
        (await database.KeyExistsAsync(key, CommandFlags.DemandMaster)).Should().BeTrue("the key {0} should exist", key);
        var (_, serverNow, ttl) = await ReadRemainingExpiryAsync(database, key, TestContext.Current.CancellationToken);
        if (deadline == DateTimeOffset.MaxValue)
        {
            ttl.Should().BeNull("the key {0} should be persistent", key);
            return;
        }

        ttl.Should().NotBeNull("the key {0} should have a TTL", key);
        var waited = serverNow - since;
        var life = deadline - writtenAt;
        ttl!.Value.Should().BeLessThanOrEqualTo(life + TimeSpan.FromSeconds(1), "the life left of {0} on the writer's clock", key);
        ttl.Value.Should().BeGreaterThanOrEqualTo(life - waited - TimeSpan.FromSeconds(1), "the life left of {0} on the writer's clock, {1} after the test read the server time", key, waited);
    }

    /// <summary>Asserts that the key exists and has the expected deadline or is persistent.</summary>
    internal static async Task AssertExpiryAsync(IDatabase database, RedisKey key, DateTimeOffset deadline)
    {
        (await database.KeyExistsAsync(key, CommandFlags.DemandMaster)).Should().BeTrue("the key {0} should exist", key);
        if (SupportsAbsoluteExpiryOn(database.Multiplexer))
        {
            DateTime? expected = deadline == DateTimeOffset.MaxValue
                ? null
                : DateTimeOffset.FromUnixTimeMilliseconds(deadline.ToUnixTimeMilliseconds()).UtcDateTime;
            var actual = await ReadExpiryAsync(database, key, TestContext.Current.CancellationToken);
            (actual?.Earliest).Should().Be(expected, "the stored deadline of {0}", key);
            return;
        }

        var (serverNow, _, ttl) = await ReadRemainingExpiryAsync(database, key, TestContext.Current.CancellationToken);
        if (deadline == DateTimeOffset.MaxValue)
        {
            ttl.Should().BeNull("the key {0} should be persistent", key);
        }
        else
        {
            ttl.Should().BeCloseTo(deadline - serverNow, TimeSpan.FromSeconds(1), "the remaining lifetime of {0}", key);
        }
    }

    private static bool SupportsAbsoluteExpiryOn(IConnectionMultiplexer redis) => GetPrimaryVersion(redis).Major >= 7;

    private static async Task<(DateTimeOffset Before, DateTimeOffset After, TimeSpan? Ttl)> ReadRemainingExpiryAsync(IDatabase database, RedisKey key, CancellationToken token)
    {
        var result = (RedisResult[]?)await database.ScriptEvaluateAsync(RemainingExpiryScript, [key], flags: CommandFlags.DemandMaster).WaitAsync(token)
            ?? throw new InvalidOperationException("The server did not return its time and remaining lifetime.");
        var milliseconds = (long)result[4];
        return (FromServerTime(result[0], result[1]), FromServerTime(result[2], result[3]), milliseconds < 0 ? null : TimeSpan.FromMilliseconds(milliseconds));
    }

    private static DateTimeOffset FromServerTime(RedisResult seconds, RedisResult microseconds) =>
        DateTimeOffset.FromUnixTimeSeconds((long)seconds).AddMilliseconds((long)microseconds / 1000);
}

[CollectionDefinition("RedisIntegration")]
public sealed class RedisIntegrationCollection : ICollectionFixture<RedisFixture>, ICollectionFixture<UiPath.Caching.Tests.Redis.RedisContainerFixture>;
