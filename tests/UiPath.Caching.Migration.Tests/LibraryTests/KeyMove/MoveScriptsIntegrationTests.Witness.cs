using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public partial class MoveScriptsIntegrationTests
{
    private static readonly WitnessDigest KnownDigest = new(7, 1234567890123, true);

    public static TheoryData<int, int> CheckpointCounts => new MatrixTheoryData<int, int>([0, 1, 2, 3], [0, 1, 2, 3]);

    [Theory]
    [MemberData(nameof(CheckpointCounts))]
    public async Task The_summary_answer_is_one_flat_list(int tokens, int peers)
    {
        await using var env = await NewEnvironmentAsync(useScripts: true);
        var keys = WitnessKeys(env);
        await SeedWitnessAsync(env, keys, tokens, peers);

        var reply = (RedisResult[])(await env.Db.ScriptEvaluateAsync(
            MoveScripts.SampleWitnessScript,
            [
                keys.Key.Effect.Control, keys.Key.Effect.Data, keys.Key.Effect.Tokens, keys.Key.PeerWitnesses,
                keys.Key.TokenDigest, keys.Key.PeerDigest, keys.Checkpoints.Tokens, keys.Checkpoints.PeerWitnesses,
            ],
            [MoveTestEnvironment.Id, "1", "0"]))!;

        reply.Should().OnlyContain(part => part.Length == -1, "a nested array costs the server time");
        reply.Should().HaveCount(9 + tokens + peers);
    }

    [Theory]
    [MemberData(nameof(CheckpointCounts))]
    public async Task A_summary_sample_says_the_same_with_and_without_scripts(int tokens, int peers)
    {
        foreach (var useScripts in new[] { true, false })
        {
            await using var env = await NewEnvironmentAsync(useScripts);
            var keys = WitnessKeys(env);
            await SeedWitnessAsync(env, keys, tokens, peers);
            await env.Db.StringSetAsync(keys.Key.Effect.Data, "value");
            await SeedDigestAsync(env, keys.Key.TokenDigest);
            await SeedDigestAsync(env, keys.Key.PeerDigest);

            var sample = await SummaryAsync(env, keys);

            sample.Value.Should().Be((RedisValue)"value");
            sample.Summary.Should().Be(new WitnessSummary(2, KnownDigest, 1, KnownDigest));
            ShouldHoldCheckpoints(sample, tokens, peers);
        }
    }

    // A nil ends or shifts a Lua table, so a part that is missing must keep its place in the answer.
    [Theory]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task A_missing_value_or_digest_keeps_its_place_in_a_summary_sample(bool useScripts, bool tokenDigest, bool peerDigest)
    {
        await using var env = await NewEnvironmentAsync(useScripts);
        var keys = WitnessKeys(env);
        await SeedWitnessAsync(env, keys, tokens: 2, peers: 3);
        if (tokenDigest)
        {
            await SeedDigestAsync(env, keys.Key.TokenDigest);
        }

        if (peerDigest)
        {
            await SeedDigestAsync(env, keys.Key.PeerDigest);
        }

        var sample = await SummaryAsync(env, keys);

        sample.Id.Should().Be((RedisValue)MoveTestEnvironment.Id);
        sample.Value.IsNull.Should().BeTrue();
        var missing = WitnessDigest.Parse(RedisValue.Null, RedisValue.Null);
        sample.Summary.Should().Be(new WitnessSummary(2, tokenDigest ? KnownDigest : missing, 1, peerDigest ? KnownDigest : missing));
        ShouldHoldCheckpoints(sample, tokens: 2, peers: 3);
    }

    private static InstanceWitnessKeys WitnessKeys(MoveTestEnvironment env) =>
        new(
            new InstanceKeyRecords(
                new CheckedMoveKeys(env.Ctl, env.Fence, env.Make("data"), env.Make("marker"), env.Make("tokens")),
                env.Make("peers"),
                env.Make("token-digest"),
                env.Make("peer-digest")),
            new CheckpointKeys(env.Ctl, env.Make("checkpoint-tokens"), env.Make("checkpoint-peers")));

    private static async Task SeedWitnessAsync(MoveTestEnvironment env, InstanceWitnessKeys keys, int tokens, int peers)
    {
        await env.Db.SetAddAsync(keys.Key.Effect.Tokens, ["one", "two"]);
        await env.Db.SetAddAsync(keys.Key.PeerWitnesses, ["one"]);
        await env.Db.SetAddAsync(keys.Checkpoints.Tokens, Checkpoints("own", tokens));
        await env.Db.SetAddAsync(keys.Checkpoints.PeerWitnesses, Checkpoints("peer", peers));
    }

    private static Task SeedDigestAsync(MoveTestEnvironment env, RedisKey digest) =>
        env.Db.HashSetAsync(digest, [new HashEntry("n", KnownDigest.Count), new HashEntry("s", KnownDigest.Sum)]);

    private static async Task<WitnessSample> SummaryAsync(MoveTestEnvironment env, InstanceWitnessKeys keys) =>
        (await env.Scripts.SampleWitnessAsync(keys, MoveTestEnvironment.Id, WitnessData.Value, full: false))!.Value;

    private static void ShouldHoldCheckpoints(WitnessSample sample, int tokens, int peers)
    {
        sample.Checkpoints.Tokens.Should().BeEquivalentTo(Checkpoints("own", tokens));
        sample.Checkpoints.PeerWitnesses.Should().BeEquivalentTo(Checkpoints("peer", peers));
    }

    private static RedisValue[] Checkpoints(string name, int count) => [.. Enumerable.Range(1, count).Select(number => (RedisValue)$"{name}-{number}")];
}
