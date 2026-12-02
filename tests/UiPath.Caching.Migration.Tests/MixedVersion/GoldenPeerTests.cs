using System.Text;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove.Harness;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class GoldenPeerTests(RedisFixture fixture)
{
    [Theory(Timeout = 30_000)]
    [InlineData("hello", "{\"t\":\"string\",\"v\":\"hello\"}")]
    [InlineData("", "{\"t\":\"string\",\"v\":\"\"}")]
    [InlineData("café <tag> & \"🚀\"", """{"t":"string","v":"caf\u00E9 \u003Ctag\u003E \u0026 \u0022\uD83D\uDE80\u0022"}""")]
    public async Task Separate_peers_exchange_the_golden_value_on_the_same_key(string value, string bytes)
    {
        var token = TestContext.Current.CancellationToken;
        await using var peers = await GoldenPeers.StartAsync(fixture, broadcast: false, token);
        var key = "Mixed:Key";
        RedisKey physicalKey = $"n:{peers.Scope},c:{key}";
        var expectedBytes = Encoding.UTF8.GetBytes(bytes);
        foreach (var writer in peers.All)
        {
            await writer.WriteAsync(key, value, token);
            Assert.Equal(expectedBytes, (byte[]?)await peers.Db.StringGetAsync(physicalKey));
            Assert.True(await peers.Db.KeyTimeToLiveAsync(physicalKey) > TimeSpan.Zero);
            foreach (var reader in peers.All)
            {
                Assert.Equal(value, await reader.ReadSharedAsync(key, token));
            }

            await writer.RemoveAsync(key, token);
            foreach (var reader in peers.All)
            {
                Assert.Null(await reader.ReadSharedAsync(key, token));
            }
        }
    }

    [Fact(Timeout = 30_000)]
    public async Task A_dropped_message_does_not_keep_stale_data_beyond_the_local_cap()
    {
        var token = TestContext.Current.CancellationToken;
        await using var peers = await GoldenPeers.StartAsync(fixture, broadcast: true, token);
        await MixedVersionScenario.ProbeAsync(peers.Current, [peers.Legacy], InvalidationDelivery.Dropped, token);
        await MixedVersionScenario.ProbeAsync(peers.Legacy, [peers.Current], InvalidationDelivery.Delivered, token);
        await MixedVersionScenario.ProbeAsync(peers.Source, [peers.Legacy, peers.Current], InvalidationDelivery.Unpublished, token);
    }

    [Fact(Timeout = 30_000)]
    public async Task A_rollout_and_rollback_keep_acknowledged_values_across_process_kills()
    {
        var token = TestContext.Current.CancellationToken;
        await using var peers = await GoldenPeers.StartAsync(fixture, broadcast: false, token);
        const string key = "rollout";
        await peers.Source.WriteAsync(key, "source", token);
        Assert.Equal("source", await peers.Legacy.ReadSharedAsync(key, token));
        Assert.Equal("source", await peers.Current.ReadSharedAsync(key, token));
        await MixedVersionScenario.ProbeAsync(peers.Source, [peers.Legacy, peers.Current], InvalidationDelivery.Unpublished, token);

        await peers.StopAsync(PeerBinary.Released);
        await peers.Current.WriteAsync(key, "candidate", token);
        Assert.Equal("candidate", await peers.Source.ReadSharedAsync(key, token));
        var released = await peers.StartReplacementAsync(PeerBinary.Released, token);
        Assert.Equal("candidate", await released.ReadSharedAsync(key, token));
        await MixedVersionScenario.ProbeAsync(peers.Current, [released], InvalidationDelivery.Unpublished, token);

        await peers.StopAsync(PeerBinary.Current);
        await released.WriteAsync(key, "rollback", token);
        Assert.Equal("rollback", await peers.Source.ReadSharedAsync(key, token));
        var current = await peers.StartReplacementAsync(PeerBinary.Current, token);
        Assert.Equal("rollback", await current.ReadSharedAsync(key, token));
        await MixedVersionScenario.ProbeAsync(released, [current], InvalidationDelivery.Unpublished, token);
    }

    [Theory(Timeout = 30_000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_promotion_held_across_an_acknowledged_delete_cannot_restore_the_source_value(bool scripts)
    {
        var token = TestContext.Current.CancellationToken;
        await using var sides = await Placement.OpenAsync(fixture, Placement.Two, scripts, noOrigin: false, sourceCodec: new GoldenMoveCodec());
        var kit = sides.Kit;
        const string key = "held";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync("S3");
        await sides.SyncAsync(key);
        await using var source = new PeerProcess(sides.LDb.Multiplexer.GetEndPoints()[0].ToString()!, kit.Unique, "source", MixedVersionScenario.LocalCap, broadcast: false, PeerBinary.Source);
        await source.ExecuteAsync(new PeerCommand("raw-write", kit.L(key), "before"), token);

        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.Publish && nth == 1)
            {
                parked.SetResult();
                await resume.Task.WaitAsync(token);
            }
        };
        var promotion = kit.Client.ReadAsync(key, token).AsTask();
        try
        {
            await parked.Task.WaitAsync(token);
            Assert.Equal(WriteOutcome.Committed, (await kit.Client.RemoveAsync(key, token)).Outcome);
        }
        finally
        {
            resume.TrySetResult();
        }

        Assert.Equal(ReadOutcome.Absent, (await promotion).Kind);
        Assert.False(await sides.LDb.KeyExistsAsync(kit.L(key)));
        Assert.False(await kit.Db.KeyExistsAsync(kit.N(key)));
    }

    private sealed class GoldenMoveCodec : IKeyMoveCodec<Item>
    {
        public byte[] Encode(Item value) => GoldenStorage.Encode(value.Name);

        public byte[]? EncodeNull() => null;

        public Decoded<Item> Decode(byte[] bytes) => GoldenStorage.Decode(bytes) is { } value
            ? Decoded<Item>.Of(new Item(value))
            : new Decoded<Item>(DecodeClass.Unreadable, null);
    }
}
