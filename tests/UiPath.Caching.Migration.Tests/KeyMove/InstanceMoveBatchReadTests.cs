using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A batch read of the router while an instance move is deployed: the real client between two servers in memory, and an application source.
public sealed class InstanceMoveBatchReadTests : RouterTestBase
{
    private const string None = "none";

    [Fact]
    public async Task A_key_with_a_local_copy_is_not_requested()
    {
        var rig = new MemoryMoveRig(Clock).At(KeyMoveStates.Off, None);
        rig.Src["lib:local"] = "kept";
        rig.Src["lib:remote"] = "read";
        var node = Open(rig);
        await node.Cache.TryGetAsync("local", Ct);
        rig.Src["lib:local"] = "changed unseen";
        rig.Src.Forget();

        (await ReadAsync(node, "local", "remote")).Should().Equal(new Item("kept"), new Item("read"));
        (await ReadAsync(node, "local", "remote")).Should().Equal(new Item("kept"), new Item("read"));

        rig.Src.Commands.Should().Equal(["MGET lib:remote"], "the second batch finds every key in the local tier");
    }

    [Theory]
    [InlineData("remove")]
    [InlineData("write")]
    [InlineData("peer")]
    [InlineData("clear")]
    public async Task A_change_during_the_batch_leaves_no_older_local_copy(string change)
    {
        var rig = new MemoryMoveRig(Clock).At(KeyMoveStates.Off, None);
        rig.Src["lib:k"] = "old";
        string[] others = ["other", "another", "third"];
        foreach (var other in others)
        {
            rig.Src["lib:" + other] = "same";
        }

        var node = Open(rig);
        rig.Src.Answering = async _ =>
        {
            switch (change)
            {
                case "remove":
                    (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);
                    break;
                case "write":
                    (await node.Cache.SetAsync("k", new Item("new"), default, Ct)).Should().Be(WriteOutcome.Committed);
                    break;
                case "peer":
                    node.Cache.EvictLocal("k");
                    break;
                default:
                    node.Cache.ResetLocal();
                    break;
            }
        };

        await ReadAsync(node, ["k", .. others]);

        rig.Src.Count("MGET").Should().Be(1);
        node.IsLocal("k").Should().BeFalse();
        others.Any(node.IsLocal).Should().Be(change != "clear", "only a clear reaches every key; a key in the stripe of k is not kept either");
    }

    [Fact]
    public async Task At_off_a_key_with_no_answer_or_an_unreadable_one_is_asked_of_the_source_and_the_others_are_not()
    {
        var rig = new MemoryMoveRig(Clock, new(SourceCluster: true)).At(KeyMoveStates.Off, None);
        rig.Src["lib:{a}"] = "1";
        rig.Src["lib:{a}bad"] = "junk:";
        rig.Src.Answering = keys => keys[0] == "lib:{b}" ? throw DatabaseHooks.Down() : Task.CompletedTask;
        foreach (var key in new[] { "{a}", "{a}bad", "{a}missing", "{b}" })
        {
            Store[key] = new Item("of the source");
        }

        var node = Open(rig);
        using var meter = new MeterCollector(CacheName);

        (await ReadAsync(node, "{a}", "{a}bad", "{a}missing", "{b}")).Should().Equal(new Item("1"), new Item("of the source"), null, new Item("of the source"));

        rig.Src.Commands.Should().BeEquivalentTo("MGET lib:{a} lib:{a}bad lib:{a}missing", "MGET lib:{b}");
        node.SourceBackend.Log.Should().BeEquivalentTo("read:{a}bad", "read:{b}");
        meter.Count(RouterTelemetry.RouterUnreadable).Should().Be(1);
        meter.Count(RouterTelemetry.RouterUnavailable).Should().Be(1);
        meter.Count(RouterTelemetry.RouterMiss).Should().Be(1);
        meter.Count(RouterTelemetry.RouterRedisHit).Should().Be(3);
    }

    [Fact]
    public async Task A_batch_the_client_does_not_answer_reads_each_missed_key_by_itself()
    {
        var rig = new MemoryMoveRig(Clock).At(KeyMoveStates.Off, None);
        rig.Src["lib:local"] = "kept";
        var node = Open(rig);
        await node.Cache.TryGetAsync("local", Ct);
        rig.Src.Forget();
        rig.Breaker.Failed();
        rig.Breaker.Failed();
        using var meter = new MeterCollector(CacheName);

        (await ReadAsync(node, "local", "a", "b")).Should().Equal(new Item("kept"), null, null);

        rig.Src.Commands.Should().BeEmpty("the breaker is open");
        meter.Summary().Should().Equal(
            "uipath.caching.router.local_hit group=g,path=library,path_reason=flag",
            "uipath.caching.router.miss group=g,path=library,path_reason=flag",
            "uipath.caching.router.miss group=g,path=library,path_reason=flag");
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(KeyMoveStates.Done)]
    public async Task A_batch_the_server_refuses_is_read_key_by_key(string stage)
    {
        var rig = new MemoryMoveRig(Clock).At(stage, stage == KeyMoveStates.Off ? None : MoverPasses.Forward);
        var server = stage == KeyMoveStates.Off ? rig.Src : rig.Dst;
        server["lib:a"] = "1";
        server["lib:b"] = "2";
        server.Answering = keys => keys.Length > 1
            ? throw new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.DemandMaster, "NOPERM User app has no permissions to run the 'mget' command")
            : Task.CompletedTask;
        var node = Open(rig);

        (await ReadAsync(node, "a", "missing", "b")).Should().Equal(new Item("1"), null, new Item("2"));

        server.Commands.Should().BeEquivalentTo("MGET lib:a lib:missing lib:b", "GET lib:a", "GET lib:missing", "GET lib:b");
        node.SourceBackend.Log.Should().BeEmpty("every key had an answer");
        node.IsLocal("a").Should().BeTrue();
    }

    [Fact]
    public async Task A_key_the_key_map_refuses_is_a_fault_of_its_own_key_only()
    {
        var rig = new MemoryMoveRig(Clock, standardKey: key => key == "bad" ? throw new InvalidOperationException("refused") : "lib:" + key).At(KeyMoveStates.Off, None);
        rig.Src["lib:a"] = "1";
        var node = Open(rig);
        using var meter = new MeterCollector(CacheName);

        (await ReadAsync(node, "a", "bad")).Should().Equal(new Item("1"), null);

        rig.Src.Commands.Should().Equal("GET lib:a");
        meter.Count(RouterTelemetry.RouterClientFault).Should().Be(1);
    }

    [Fact]
    public async Task A_stage_change_between_two_batches_reads_where_the_cache_lives()
    {
        var rig = new MemoryMoveRig(Clock).At(KeyMoveStates.Off, None);
        rig.Src["lib:a"] = "source a";
        rig.Src["lib:b"] = "source b";
        rig.Dst["lib:a"] = "destination a";
        var node = Open(rig, TimeSpan.Zero);

        (await ReadAsync(node, "a", "b")).Should().Equal(new Item("source a"), new Item("source b"));
        rig.At(KeyMoveStates.Preparing);
        (await ReadAsync(node, "a", "b")).Should().Equal(new Item("source a"), new Item("source b"));
        rig.At(KeyMoveStates.Done);
        (await ReadAsync(node, "a", "b")).Should().Equal(new Item("destination a"), null);

        rig.Src.Commands.Should().BeEquivalentTo("MGET lib:a lib:b", "GET lib:a", "GET lib:b");
        rig.Dst.Commands.Should().Equal("MGET lib:a lib:b");
    }

    [Theory]
    [InlineData("local hit")]
    [InlineData("hit")]
    [InlineData("hit without a local cap")]
    [InlineData("absent")]
    [InlineData("null")]
    [InlineData("unreadable, source hit")]
    [InlineData("unreadable, source miss")]
    [InlineData("unreadable, source down")]
    [InlineData("unavailable, source hit")]
    [InlineData("unavailable, source miss")]
    [InlineData("unavailable, source down")]
    [InlineData("breaker open")]
    [InlineData("breaker open, no origin")]
    [InlineData("pending removal")]
    [InlineData("refused key")]
    [InlineData("preparing hit")]
    [InlineData("preparing unavailable")]
    [InlineData("done hit")]
    [InlineData("done unreadable, source hit")]
    [InlineData("done unavailable, source hit")]
    [InlineData("done unavailable, cut over")]
    [InlineData("no state")]
    [InlineData("source path")]
    [InlineData("bypass")]
    [InlineData("held")]
    [InlineData("stopped")]
    public async Task A_batch_of_one_key_matches_the_single_read(string state)
    {
        var single = await ObserveAsync(state, "single", async node => await node.Cache.TryGetAsync("k", Ct));
        var batch = await ObserveAsync(state, "batch", async node => (await ReadAsync(node, "k"))[0]);

        batch.Value.Should().Be(single.Value);
        batch.Local.Should().Be(single.Local);
        batch.Deadline.Should().Be(single.Deadline);
        batch.Source.Should().Equal(single.Source);
        batch.Counters.Should().Equal(single.Counters);
        single.Batches.Should().Be(0);
        var oneCopy = !state.StartsWith("preparing", StringComparison.Ordinal);
        (batch.Gets, batch.Batches).Should().Be(oneCopy ? (0, single.Gets) : (single.Gets, 0));
    }

    private static ValueTask<Item?[]> ReadAsync(TestNode node, params string[] keys) => ReadAsync(node, node.CacheName, keys);

    private static async ValueTask<Item?[]> ReadAsync(TestNode node, string cache, string[] keys) =>
        [.. (await node.Router.Get<Item>(cache).GetAsync([.. keys.Select(key => new CacheKey(key))], Ct)).Select(pair => pair.Value)];

    private static void Script(string state, MemoryMoveRig rig, TestNode node)
    {
        var server = state.StartsWith("done", StringComparison.Ordinal) ? rig.Dst : rig.Src;
        if (state.Contains("unreadable", StringComparison.Ordinal))
        {
            server["lib:k"] = "junk:";
        }
        else if (state.Contains("unavailable", StringComparison.Ordinal))
        {
            server.Answering = _ => throw DatabaseHooks.Down();
        }
        else if (state != "absent")
        {
            server["lib:k"] = state == "null" ? "null:" : "v";
        }

        if (state.EndsWith("source down", StringComparison.Ordinal))
        {
            node.SourceBackend.ReadOverride = ReadOutcome.Unavailable;
        }

        if (state.StartsWith("breaker open", StringComparison.Ordinal))
        {
            rig.Breaker.Failed();
            rig.Breaker.Failed();
        }
    }

    private static async Task PrepareAsync(string state, MemoryMoveRig rig, TestNode node)
    {
        switch (state)
        {
            case "local hit":
                await node.Cache.TryGetAsync("k", Ct);
                break;
            case "pending removal":
                rig.Src.WriteFails = new RedisTimeoutException(CommandFlags.DemandMaster, "no reply", CommandStatus.Sent);
                (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);
                break;
            case "done unavailable, cut over":
                node.EvaluateCutovers();
                node.Core.CutoverFor("g")!.Applied.Should().BeTrue();
                break;
            case "stopped":
                await node.StopAsync();
                break;
        }
    }

    private static MemoryMoveRig Place(string state, MemoryMoveRig rig) => state switch
    {
        "no state" => rig,
        _ when state.StartsWith("done", StringComparison.Ordinal) => rig.At(KeyMoveStates.Done),
        _ when state.StartsWith("preparing", StringComparison.Ordinal) => rig.At(KeyMoveStates.Preparing),
        _ => rig.At(KeyMoveStates.Off, None),
    };

    private static Func<string, bool>? Cutover(string state) => state switch
    {
        "held" => _ => false,
        "done unavailable, cut over" => _ => true,
        _ => null,
    };

    private async Task<Observed> ObserveAsync(string state, string role, Func<TestNode, Task<Item?>> read)
    {
        var name = $"{role}{Guid.NewGuid():N}"[..14];
        var store = new Dictionary<string, Item>();
        if (!state.EndsWith("source miss", StringComparison.Ordinal))
        {
            store["k"] = new Item("of the source");
        }

        Func<string, string>? map = state == "refused key" ? _ => throw new InvalidOperationException("refused") : null;
        var rig = Place(state, new MemoryMoveRig(Clock, noOrigin: state.EndsWith("no origin", StringComparison.Ordinal), standardKey: map));
        var cutover = Cutover(state);
        var node = Own(TestNode.Create(
            Bus,
            Clock,
            store,
            name,
            useLibrary: _ => state != "source path",
            localCap: state == "hit without a local cap" ? TimeSpan.Zero : null,
            library: rig.Client,
            bypass: state == "bypass" ? TestFlag.On : null,
            cutoverWhen: cutover,
            cutoverStore: cutover is null ? null : new FakeCutoverStore()));
        Script(state, rig, node);
        await PrepareAsync(state, rig, node);
        rig.Src.Forget();
        rig.Dst.Forget();
        var asked = node.SourceBackend.Log.Count;
        using var meter = new MeterCollector(name);

        var value = await read(node);

        object? local = null;
        DateTimeOffset deadline = default;
        if (state != "stopped")
        {
            node.Core.Tier.TryGet(new LocalKey(name, "k"), node.Cache.Epoch, out local, out deadline);
        }

        return new Observed(value, local, deadline, [.. node.SourceBackend.Log.Skip(asked)], rig.Src.Count("GET") + rig.Dst.Count("GET"), rig.Src.Count("MGET") + rig.Dst.Count("MGET"), meter.Summary());
    }

    private TestNode Open(MemoryMoveRig rig, TimeSpan? localCap = null) => Own(TestNode.Create(Bus, Clock, Store, CacheName, localCap: localCap, library: rig.Client));

    private sealed record Observed(Item? Value, object? Local, DateTimeOffset Deadline, IReadOnlyList<string> Source, int Gets, int Batches, IReadOnlyList<string> Counters);
}
