using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The drained side of a set cache across two instances: each side is read and discarded on its own instance, and the sides share one key text.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceSetDrainTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_drain_waits_on_a_set_the_old_side_holds_and_passes_once_it_is_popped(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        var drain = DrainOf(kit);
        var side = Drained(kit);
        await kit.AddAsync(Holder(kit), "a", "b");

        var residue = await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct);

        residue.Sets.Should().Equal((kit.SetKey, 2L));
        (await kit.Client.PopAsync<string>(InstanceSetKit.Key, 5, null, Ct)).Should().HaveCount(2);
        kit.Rig.Kit.Time.Advance(SetDrainGate.ReuseFor);
        (await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct)).IsEmpty.Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_approved_discard_deletes_the_set_on_the_old_instance_only(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        var drain = DrainOf(kit);
        var side = Drained(kit);
        await kit.AddAsync(Holder(kit), "a", "b");
        await kit.AddAsync(Receiver(kit), "c");
        var approved = await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct);

        (await drain.DiscardAsync(kit.Rig.Kit.Group, kit.State, side, approved)).Should().Be((1, false));

        (await kit.Db(Holder(kit)).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
        (await kit.MembersAsync(Receiver(kit))).Should().Equal("c");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_discard_after_the_count_changed_refuses_and_keeps_the_set(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        var drain = DrainOf(kit);
        var side = Drained(kit);
        await kit.AddAsync(Holder(kit), "a", "b");
        var approved = await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct);
        await kit.Db(Holder(kit)).SetRemoveAsync(kit.SetKey, "a");

        (await drain.DiscardAsync(kit.Rig.Kit.Group, kit.State, side, approved)).Should().Be((0, true));

        (await kit.MembersAsync(Holder(kit))).Should().Equal("b");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_discard_never_reaches_the_target_instance(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        var drain = DrainOf(kit);
        var side = reverse ? DrainSides.Old : DrainSides.New;
        await kit.AddAsync(Receiver(kit), "c");
        var onTarget = await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct);

        (await drain.DiscardAsync(kit.Rig.Kit.Group, kit.State, side, onTarget)).Should().Be((0, false));

        (await kit.MembersAsync(Receiver(kit))).Should().Equal("c");
    }

    // The set client writes the router's key on both servers, whatever the standard layout of the cache is.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_drain_finds_and_discards_the_set_under_the_key_its_client_writes(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        var drain = DrainOf(kit, [SetOf(kit) with { StandardPattern = "n:queue:*", FormatStandard = key => "n:queue:" + key, ParseStandard = key => key.StartsWith("n:queue:", StringComparison.Ordinal) ? key["n:queue:".Length..] : null }]);
        var side = Drained(kit);
        await kit.AddAsync(Holder(kit), "a", "b");

        var residue = await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, side, Ct);

        residue.Sets.Should().Equal((kit.SetKey, 2L));
        (await drain.DiscardAsync(kit.Rig.Kit.Group, kit.State, side, residue)).Should().Be((1, false));
        (await kit.Db(Holder(kit)).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
    }

    [Fact]
    public async Task A_group_with_no_set_cache_holds_nothing()
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        var drain = DrainOf(kit, caches: []);

        drain.Holds(kit.Rig.Kit.Group).Should().BeFalse();
        (await drain.ResidueAsync(kit.Rig.Kit.Group, kit.State.Id, DrainSides.Old, Ct)).IsEmpty.Should().BeTrue();
        DrainOf(kit).Holds(kit.Rig.Kit.Group).Should().BeTrue();
    }

    // The old side is the source and the new side the destination, so the side that drains is the one the state's target leaves.
    private static string Drained(InstanceSetKit kit) => kit.Reverse ? DrainSides.New : DrainSides.Old;

    private static RecordSide Holder(InstanceSetKit kit) => kit.Other;

    private static RecordSide Receiver(InstanceSetKit kit) => kit.Target;

    private static KeyMoveCache SetOf(InstanceSetKit kit)
    {
        var prefix = kit.Rig.Kit.LibraryPrefix;
        return new("queue", kit.Rig.Kit.Group, true, false, false, null, prefix + "queue*", key => prefix + key, key => key[prefix.Length..], prefix + "queue*", key => prefix + key, key => key[prefix.Length..], Kind: KeyMoveKind.Set);
    }

    private static InstanceSetDrain DrainOf(InstanceSetKit kit, IReadOnlyList<KeyMoveCache>? caches = null)
    {
        caches ??= [SetOf(kit)];
        return new InstanceSetDrain(GateOn(kit, RecordSide.Src, caches), GateOn(kit, RecordSide.Dst, caches));
    }

    private static SetDrainGate GateOn(InstanceSetKit kit, RecordSide side, IReadOnlyList<KeyMoveCache> caches)
    {
        var rig = kit.Rig.Kit;
        var (mux, prefix, capabilities) = side == RecordSide.Src ? (rig.SrcMux, rig.SrcPrefix, rig.SrcCapabilities) : (rig.DstMux, string.Empty, rig.DstCapabilities);
        var db = kit.Db(side);
        var topology = new MultiplexerTopology(mux, prefix, true, capabilities.Version);
        var scanner = new MasterScanner(mux.GetServers, topology, db.Database, prefix, rig.Time, TimeSpan.Zero);
        return new SetDrainGate(scanner, db, capabilities.MoveScriptsOn(db, side == RecordSide.Src ? "src" : "dst"), rig.Placement.Names(side), caches, rig.Time, sidesOnInstances: true);
    }
}
