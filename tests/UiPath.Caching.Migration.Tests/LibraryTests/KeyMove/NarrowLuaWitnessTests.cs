using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The digest of a set of proofs is compared between two servers, so a server whose C long has 32 bits must give the same one.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class NarrowLuaWitnessTests(RedisContainerFixture fixture)
{
    private static readonly string[] Tokens = ["a|1", "a|2", "b|1", "node|0001|x", string.Empty];

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_digest_of_a_set_is_the_same_on_every_server(bool narrow)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        const string Script = MoveScripts.WitnessDigestLua + """
            for _, token in ipairs(ARGV) do
                redis.call('SADD', KEYS[1], token)
                track_added(redis.call, KEYS[1], KEYS[2], token)
            end
            rebuild_digest(KEYS[1], KEYS[3])
            return redis.call('HGET', KEYS[2], 's') .. '|' .. redis.call('HGET', KEYS[3], 's')
            """;
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var db = mux.GetDatabase();
        var tag = $"it-nw-{{{Guid.NewGuid():N}}}";
        RedisKey[] keys = [$"{tag}:set", $"{tag}:added", $"{tag}:rebuilt"];
        try
        {
            var sums = (string?)await db.ScriptEvaluateAsync(narrow ? NarrowLua.Of(Script) : Script, keys, [.. Tokens.Select(token => (RedisValue)token)]);

            var expected = Tokens.Sum(Hash).ToString(CultureInfo.InvariantCulture);
            sums.Should().Be($"{expected}|{expected}");
        }
        finally
        {
            await db.KeyDeleteAsync(keys);
        }
    }

    // The first 40 bits of the SHA1, which is what the script takes from its hex text.
    private static long Hash(string token)
    {
        Span<byte> number = stackalloc byte[8];
        SHA1.HashData(Encoding.UTF8.GetBytes(token)).AsSpan(0, 5).CopyTo(number[3..]);
        return BinaryPrimitives.ReadInt64BigEndian(number);
    }
}
