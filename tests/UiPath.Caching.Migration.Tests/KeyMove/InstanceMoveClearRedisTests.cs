using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClearRedisTests(TwoServerFixture fixture)
{
    private const string Value = "v1";

    private static readonly string[] Keys = ["items:a", "items:b"];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_clear_leaves_no_key_of_the_cache_on_either_instance(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = Clearing(rig);
        foreach (var key in Keys)
        {
            (await client.SetAsync(key, new Item(Value), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        }

        await ClearAsync(client);

        foreach (var key in Keys)
        {
            (await client.ReadAsync(key, Ct)).Kind.Should().Be(ReadOutcome.Absent);
            (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, key))).Should().BeFalse();
            (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, key))).Should().BeFalse();
        }
    }

    [Fact]
    public async Task A_clear_while_copying_deletes_a_value_the_mover_has_not_reached_and_one_on_both_sides()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var client = Clearing(rig);
        (await client.SetAsync("items:a", new Item(Value), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, "items:a"), ItemCodec.Instance.Encode(new Item("old")));
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, "items:c"), ItemCodec.Instance.Encode(new Item("old")));
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, "other:c"), "kept");

        await ClearAsync(client);

        (await client.ReadAsync("items:a", Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await client.ReadAsync("items:c", Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "items:c"))).Should().BeFalse();
        (await rig.Raw(RecordSide.Src).StringGetAsync(rig.Data(RecordSide.Src, "other:c"))).Should().Be((RedisValue)"kept");
    }

    [Fact]
    public async Task A_failover_during_the_scan_makes_the_clear_unavailable()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var generations = new FailingOver(rig.Kit.Generations);
        var client = Clearing(rig, generations);
        (await client.SetAsync("items:a", new Item(Value), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        var clear = () => ClearAsync(client);

        await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'items'*void*");
        generations.Reads.Should().Be(4, "the first side's scan read the pair before and after, and the second side never started");
    }

    private static async Task ClearAsync(InstanceMoveClient<Item> client)
    {
        using var held = client.AdmitClear();
        await client.ClearAsync(client.StartClear(held), Ct);
    }

    private static InstanceMoveClient<Item> Clearing(InstanceMoveRig rig, IGenerationSource? generations = null)
    {
        var kit = rig.Kit;
        var src = new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]);
        var dst = new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]);
        var sides = new InstanceMoverSides(src, dst, Primaries, generations ?? kit.Generations, kit.Views.Changes, new InstanceRollWatch());
        var scan = new InstanceKeyScan(sides, new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix), count: 1);
        return new InstanceMoveClient<Item>(kit.Group, rig.Cache, key => kit.LibraryPrefix + key, ItemCodec.Instance, new Scanning(rig.Runtime, scan), kit.Time, () => InstanceMoveRig.Settle);

        Task<IReadOnlyList<IServer>> Primaries(RecordSide side, CancellationToken cancellationToken)
        {
            var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
            return Task.FromResult<IReadOnlyList<IServer>>([mux.GetServer(mux.GetEndPoints()[0])]);
        }
    }

    // The destination's primary fails over to a replica with another run id after the first pair is read.
    private sealed class FailingOver(IGenerationSource inner) : IGenerationSource
    {
        public int Reads { get; private set; }

        public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
        {
            Reads++;
            var generation = await inner.ReadAsync(side, cancellationToken).ConfigureAwait(false);
            return Reads > 2 && side == RecordSide.Dst && generation is { } read ? read with { RunId = "promoted" } : generation;
        }
    }

    private sealed class Scanning(InstanceMoveRuntimeStub inner, IInstanceKeyScan scan) : IInstanceMoveRuntime, IInstanceKeyScan
    {
        public InstanceWitness Witness => inner.Witness;

        public InstanceWriter Writer => inner.Writer;

        public InstanceSourceBreaker Breaker => inner.Breaker;

        public StateRecord? State(string group) => inner.State(group);

        public bool ControlsAgree(string group, string id) => inner.ControlsAgree(group, id);

        public KeyMoveData DataOf(RecordSide side) => inner.DataOf(side);

        public InstanceAdmission? Admit(string group) => inner.Admit(group);

        public IAsyncEnumerable<string> KeysAsync(string group, string cacheId, RecordSide side, CancellationToken cancellationToken) =>
            scan.KeysAsync(group, cacheId, side, cancellationToken);
    }
}
