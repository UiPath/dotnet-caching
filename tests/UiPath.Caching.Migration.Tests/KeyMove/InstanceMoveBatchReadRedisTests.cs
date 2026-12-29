using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The commands a batch read of the router costs the two servers of an instance move.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveBatchReadRedisTests(TwoServerFixture fixture) : RouterTestBase
{
    [Theory]
    [InlineData(KeyMoveStates.Off, true)]
    [InlineData(KeyMoveStates.Done, false)]
    [InlineData(InstanceMoveRig.DoneSwept, false)]
    public async Task Where_one_server_holds_the_cache_a_batch_is_one_command_on_it(string stage, bool onSource)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        await SetAsync(rig, "a", "1");
        await SetAsync(rig, "b", "2");
        await SetAsync(rig, "bad", "junk:");
        var node = Open(rig);
        var before = await SentAsync(rig);

        (await ReadAsync(node, "a", "missing", "bad", "b", "a")).Should().Equal(new Item("1"), null, null, new Item("2"), new Item("1"));

        var batch = await SentAsync(rig);
        (batch - before).Should().Be(onSource ? new Sent(0, 1, 0, 0) : new Sent(0, 0, 0, 1));
        await node.Cache.TryGetAsync("a", Ct);
        ((await SentAsync(rig)) - batch).Should().Be(onSource ? new Sent(1, 0, 0, 0) : new Sent(0, 0, 1, 0), "a read of one key is one command too");
    }

    [Fact]
    public async Task While_both_servers_hold_copies_a_batch_costs_and_answers_as_its_single_reads()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Off);
        await SetAsync(rig, "left", "on the source");
        await rig.UseAsync(KeyMoveStates.Copying);
        await SetAsync(rig, "moved", "on the destination");
        var node = Open(rig);
        string[] keys = ["left", "moved", "missing"];
        var before = await SentAsync(rig);

        var batch = await ReadAsync(node, keys);

        var afterBatch = await SentAsync(rig);
        var singles = new List<Item?>();
        foreach (var key in keys)
        {
            singles.Add(await node.Cache.TryGetAsync(key, Ct));
        }

        batch.Should().Equal(singles).And.Equal(new Item("on the source"), new Item("on the destination"), null);
        (afterBatch - before).Should().Be((await SentAsync(rig)) - afterBatch);
        (afterBatch - before).Batches.Should().Be(0);
    }

    [Fact]
    public async Task Batches_around_stage_changes_answer_with_the_latest_values()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var node = Open(rig);
        await rig.UseAsync(KeyMoveStates.Off);
        await SetAsync(rig, "a", "a1");
        await SetAsync(rig, "b", "b1");
        await SetAsync(rig, "c", "c1");
        (await ReadAsync(node, "a", "b", "c")).Should().Equal(new Item("a1"), new Item("b1"), new Item("c1"));

        await rig.UseAsync(KeyMoveStates.Copying);
        (await ReadAsync(node, "a", "b", "c")).Should().Equal(new Item("a1"), new Item("b1"), new Item("c1"));
        await SetAsync(rig, "a", "a2");
        await SetAsync(rig, "c", "c2");
        (await rig.Client.RemoveAsync("b", Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await ReadAsync(node, "a", "b", "c")).Should().Equal(new Item("a2"), null, new Item("c2"));

        await rig.UseAsync(KeyMoveStates.Done);
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, "a"), "left behind");
        (await ReadAsync(node, "a", "b", "c")).Should().Equal(new Item("a2"), null, new Item("c2"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_batch_of_a_cluster_is_one_command_per_slot(bool onSource)
    {
        var endpoint = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrEmpty(endpoint), "Set REDIS_CLUSTER_CONNECTION_STRING to run the cluster batch test.");
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await using var cluster = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        var kit = rig.Kit;
        var prefix = $"batch{Guid.NewGuid():N}:";
        var database = cluster.GetDatabase().WithKeyPrefix(prefix);
        using var views = onSource
            ? MoveViews.Create(database, rig.ReadsOn(RecordSide.Dst), prefix)
            : MoveViews.Create(rig.ReadsOn(RecordSide.Src), database, kit.SrcPrefix, prefix);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: !onSource, srcCluster: onSource);
        var runtime = new InstanceMoveRuntimeStub
        {
            Witness = placement.Witnesses(kit.Generations, kit.Time),
            Writer = rig.Runtime.Writer,
            Breaker = rig.Breaker,
            Time = kit.Time,
            Current = InstanceMoveRig.At((await kit.ReadStateAsync())!, onSource ? KeyMoveStates.Off : KeyMoveStates.Done),
        };
        var client = new InstanceMoveClient<Item>(kit.Group, rig.Cache, key => kit.LibraryPrefix + key, ItemCodec.Instance, runtime, kit.Time, () => InstanceMoveRig.Settle);
        string[] keys = ["{t}1", "one", "two", "{t}2", "three", "four", "{t}1"];
        foreach (var key in keys)
        {
            await database.StringSetAsync(kit.LibraryPrefix + key, "value of " + key, TimeSpan.FromMinutes(1));
        }

        var node = Own(TestNode.Create(Bus, Clock, Store, CacheName, localCap: TimeSpan.Zero, library: client));
        var before = await ClusterBatchesAsync(cluster);

        (await ReadAsync(node, keys)).Should().Equal(keys.Select(key => new Item("value of " + key)));

        var slots = keys.Select(key => cluster.GetHashSlot(prefix + kit.LibraryPrefix + key)).Distinct().Count();
        slots.Should().BeGreaterThan(1).And.BeLessThan(keys.Length);
        ((await ClusterBatchesAsync(cluster)) - before).Should().Be(slots);
    }

    private static async Task SetAsync(InstanceMoveRig rig, string key, string value) =>
        (await rig.Client.SetAsync(key, new Item(value), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

    private static async ValueTask<Item?[]> ReadAsync(TestNode node, params string[] keys) =>
        [.. (await node.Router.Get<Item>(node.CacheName).GetAsync([.. keys.Select(key => new CacheKey(key))], Ct)).Select(pair => pair.Value)];

    // The tests of this collection run one at a time, so the counts of a server are the running test's own.
    private static async Task<Sent> SentAsync(InstanceMoveRig rig)
    {
        var src = (string)(await rig.Raw(RecordSide.Src).ExecuteAsync("INFO", "commandstats"))!;
        var dst = (string)(await rig.Raw(RecordSide.Dst).ExecuteAsync("INFO", "commandstats"))!;
        return new Sent(Calls(src, "get"), Calls(src, "mget"), Calls(dst, "get"), Calls(dst, "mget"));
    }

    private static async Task<long> ClusterBatchesAsync(ConnectionMultiplexer cluster)
    {
        var calls = 0L;
        foreach (var server in cluster.GetServers().Where(server => !server.IsReplica))
        {
            calls += Calls((string)(await server.ExecuteAsync("INFO", "commandstats"))!, "mget");
        }

        return calls;
    }

    private static long Calls(string stats, string command)
    {
        var line = stats.Split('\n').FirstOrDefault(entry => entry.StartsWith($"cmdstat_{command}:calls=", StringComparison.Ordinal));
        return line is null ? 0 : long.Parse(line.Split('=', ',')[1], System.Globalization.CultureInfo.InvariantCulture);
    }

    private TestNode Open(InstanceMoveRig rig) => Own(TestNode.Create(Bus, Clock, Store, CacheName, localCap: TimeSpan.Zero, library: rig.Client));

    private readonly record struct Sent(long SrcGet, long SrcBatch, long DstGet, long DstBatch)
    {
        public long Batches => SrcBatch + DstBatch;

        public static Sent operator -(Sent later, Sent earlier) =>
            new(later.SrcGet - earlier.SrcGet, later.SrcBatch - earlier.SrcBatch, later.DstGet - earlier.DstGet, later.DstBatch - earlier.DstBatch);
    }
}
