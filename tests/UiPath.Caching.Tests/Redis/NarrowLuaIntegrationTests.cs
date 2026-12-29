using StackExchange.Redis;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The scripts of the library on a server whose C long has 32 bits, as Redis on Windows, which Azure Cache for Redis runs.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class NarrowLuaIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private const long Written = 1;
    private const long Lost = 2;
    private const long Stored = 1_800_000_000_014;

    private ConnectionMultiplexer? _mux;

    private IDatabase Db => (_mux ??= ConnectionMultiplexer.Connect(fixture.ConnectionString)).GetDatabase();

    [Fact]
    public async Task The_prelude_answers_what_a_server_with_a_32_bit_long_answers()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        const string Script = """
            return {string.format('%d', 1800000000123), string.format('%s:%d%%:%d', 'a', 7, -3000000000), string.format('%.0f', 1800000000123),
              string.format('%.0f', tonumber('ffffffffff', 16)), string.format('%.0f', tonumber('fffffffe', 16)), string.format('%08x', 4294967295), string.format('%.0f', tonumber('1800000000123'))}
            """;

        var answer = (string[]?)await Db.ScriptEvaluateAsync(NarrowLua.Of(Script));

        answer.Should().Equal("-2147483648", "a:7%:-2147483648", "1800000000123", "4294967295", "4294967294", "ffffffff", "1800000000123");
    }

    [Fact]
    public async Task A_node_entry_carries_the_whole_time_of_the_server()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        RedisKey key = $"it-nl-{Guid.NewGuid():N}";
        try
        {
            var stamp = (long)await Db.ScriptEvaluateAsync(NarrowLua.Of(NodeListStore.WriteScript), [key], ["node", "{}"]);

            ((string?)await Db.HashGetAsync(key, "node")).Should().Be($"{stamp}|{{}}");
        }
        finally
        {
            await Db.KeyDeleteAsync(key);
        }
    }

    [Theory]
    [InlineData(-1, Lost)]
    [InlineData(0, Written)]
    [InlineData(1, Written)]
    public async Task A_replayed_removal_reads_the_whole_stamp_of_a_tombstone(long later, long expected)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        RedisKey key = $"it-nl-{Guid.NewGuid():N}";
        await Db.StringSetAsync(key, TombstoneValue.Create(30_000, Stored, 3), TimeSpan.FromMinutes(10));

        var answer = (long)await Db.ScriptEvaluateAsync(
            NarrowLua.Of(RedisCache.ReplayScript),
            [key],
            ["R", Stored + later, 2_000, 30_000, TombstoneValue.Create(30_000, Stored + later, 7), RedisValue.EmptyString]);

        answer.Should().Be(expected);
    }

    public void Dispose() => _mux?.Dispose();
}
