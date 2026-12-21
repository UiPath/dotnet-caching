using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Where each record of an instance move lives, as names, databases and slots.</summary>
public sealed class MovePlacementTests
{
    private const string Library = "lib:";
    private const string App = "billing";

    private static readonly MasterCapabilities Master = new(new DnsEndPoint("m", 6379), new Version(7, 4), true, true, true, true, 1, "noeviction") { ScriptAtomic = true };

    [Fact]
    public void The_state_and_the_lease_are_on_the_dst_unprefixed_and_in_one_slot()
    {
        var kit = new Kit("{t}:", srcCluster: false, dstCluster: true);

        var (stateDb, stateKey) = kit.Placement.State("g1");
        var (leadDb, leadKey) = kit.Placement.Lead("g1");

        stateDb.Should().BeSameAs(kit.Dst);
        leadDb.Should().BeSameAs(kit.Dst);
        ((string?)stateKey).Should().Be("lib:mg:{g1}:state");
        ((string?)leadKey).Should().Be("lib:mg:{g1}:lead");
        HashSlot.Of(stateKey.ToString()).Should().Be(HashSlot.Of(leadKey.ToString()), "the script fence checks both atomically");
    }

    [Fact]
    public void The_claim_authority_is_on_the_src_prefixed_view_and_the_mirror_on_the_dst_under_the_same_name()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false);

        var (authorityDb, authorityKey) = kit.Placement.Claim(RecordSide.Src);
        var (mirrorDb, mirrorKey) = kit.Placement.Claim(RecordSide.Dst);

        authorityDb.Should().BeSameAs(kit.Src, "a plain prefixed pod reads the same key");
        mirrorDb.Should().BeSameAs(kit.Dst);
        ((string?)authorityKey).Should().Be("lib:mx:{billing}");
        ((string?)mirrorKey).Should().Be("lib:mx:{billing}");
        kit.Placement.Names(RecordSide.Src).ConnectorPrefix.Should().Be("p:");
        kit.Placement.Names(RecordSide.Dst).ConnectorPrefix.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false, false, 1, 1)]
    [InlineData(false, true, 1, 16384)]
    [InlineData(true, true, 1, 16384)]
    public void Control_records_are_one_on_the_src_under_a_tagged_prefix_and_one_per_slot_on_a_cluster_dst(bool srcCluster, bool dstCluster, int srcRecords, int dstRecords)
    {
        var kit = new Kit(srcCluster ? "{tag}:" : "p:", srcCluster, dstCluster);

        kit.Placement.Control(RecordSide.Src, "g1").Should().HaveCount(srcRecords);
        var dst = kit.Placement.Control(RecordSide.Dst, "g1");
        dst.Should().HaveCount(dstRecords);
        dst.Select(static r => r.Key.ToString()).Distinct().Should().HaveCount(dstRecords);
        foreach (var (slot, key) in dst.Where(static r => r.Slot % 997 == 0))
        {
            HashSlot.Of(key.ToString()).Should().Be(dstRecords == 1 ? HashSlot.Of(key.ToString()) : slot, "each record sits in the slot it is for");
        }
    }

    [Fact]
    public void A_dst_that_enforces_slots_takes_per_slot_records_whatever_the_server_type_says()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false, dstCapabilities: CreateCapabilities(slotEnforced: true));

        kit.Placement.Control(RecordSide.Dst, "g1").Should().HaveCount(16384);
        kit.Placement.Control(RecordSide.Src, "g1").Should().HaveCount(1);
    }

    [Fact]
    public void Every_dst_record_name_hashes_to_its_own_slot_and_the_src_record_to_the_tagged_prefix_slot()
    {
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: true);

        foreach (var (slot, key) in kit.Placement.Control(RecordSide.Dst, "g1"))
        {
            HashSlot.Of(key.ToString()).Should().Be(slot);
        }

        var src = kit.Placement.Control(RecordSide.Src, "g1");
        src.Should().ContainSingle();
        kit.Placement.Names(RecordSide.Src).SlotSet().Should().Equal(HashSlot.Of("{tag}:"));
    }

    [Fact]
    public void A_clustered_dst_with_a_tagged_prefix_names_every_record_of_a_group_in_the_prefix_slot()
    {
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: true, dstPrefix: "{dst}:");
        var slot = HashSlot.Of("{dst}:");

        kit.Placement.Names(RecordSide.Dst).ConnectorPrefix.Should().Be("{dst}:");
        kit.Placement.Control(RecordSide.Dst, "g1").Should().ContainSingle().Which.Slot.Should().Be(slot);
        kit.Placement.Names(RecordSide.Dst).SlotSet().Should().Equal(slot);
        foreach (var key in new[] { kit.Placement.State("g1").Key, kit.Placement.Lead("g1").Key, kit.Placement.Claim(RecordSide.Dst).Key })
        {
            HashSlot.Of("{dst}:", key.ToString()).Should().Be(slot, "the connection puts the prefix in front of every key");
        }
    }

    [Theory]
    [InlineData(true, "data:{k1}:x")]
    [InlineData(true, "plain-key")]
    [InlineData(false, "data:{k1}:x")]
    [InlineData(false, "plain-key")]
    public void The_forward_fence_is_the_fence_the_dst_side_checks(bool dstCluster, string standardKey)
    {
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: dstCluster);
        var side = new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), CreateCapabilities(), [Library]);

        var fence = kit.Placement.ForwardFence(standardKey);

        fence.Should().Be(side.Records("g1", standardKey).Effect.Fence);
        if (dstCluster)
        {
            HashSlot.Of(fence.ToString()).Should().Be(HashSlot.Of(standardKey), "the script needs the fence in the data key's slot");
        }
    }

    [Fact]
    public void The_forward_fence_of_an_untagged_key_is_the_hashed_instance_fence()
    {
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: true);

        kit.Placement.ForwardFence("plain-key").ToString().Should().StartWith($"{Library}mg:").And.Contain(":g:");
    }

    [Fact]
    public void A_fence_named_with_the_src_prefix_would_leave_the_standard_keys_slot_on_the_dst()
    {
        // Negative control: with the Src's tagged prefix the name passes the check, since the prefix decides both slots, but on the unprefixed Dst the fence is elsewhere.
        var swapped = new MoveKeyNames("{tag}:", Library, cluster: true);
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: true);

        var wrong = swapped.ForwardFence("plain-key");

        HashSlot.Of(wrong.ToString()).Should().NotBe(HashSlot.Of("plain-key"));
        HashSlot.Of(kit.Placement.ForwardFence("plain-key").ToString()).Should().Be(HashSlot.Of("plain-key"));
    }

    [Fact]
    public void The_reverse_fence_sits_in_the_in_place_keys_slot_on_the_src_with_the_prefix()
    {
        var kit = new Kit("{tag}:", srcCluster: true, dstCluster: true);

        var fence = kit.Placement.ReverseFence("legacy:key");

        HashSlot.Of("{tag}:", fence.ToString()).Should().Be(HashSlot.Of("{tag}:", "legacy:key"));
    }

    [Fact]
    public void Adverts_are_read_from_each_servers_own_view()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false);

        kit.Placement.Adverts(RecordSide.Src).Should().BeSameAs(kit.Src);
        kit.Placement.Adverts(RecordSide.Dst).Should().BeSameAs(kit.Dst);
    }

    [Fact]
    public void A_group_name_that_cannot_take_part_in_a_move_is_refused_for_every_record()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false);

        kit.Placement.Invoking(p => p.State("a{b")).Should().Throw<ArgumentException>();
        kit.Placement.Invoking(p => p.Control(RecordSide.Dst, "a=b")).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void The_enrollment_records_of_a_cluster_destination_name_the_control_records_by_a_glob_that_escapes_the_connection_prefix()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: true, dstPrefix: "a*b?[x]:");

        var names = kit.Placement.EnrollmentRecordNames("g1");

        names.Should().Equal(
            "a*b?[x]:lib:mg:{g1}:state",
            @"a\*b\?\[x\]:lib:mg:{*}:ctl:g1",
            "a*b?[x]:lib:mg:{g1}:state:enrollment",
            "p:lib:mg:ctl:g1:enrollment");
    }

    [Fact]
    public void The_enrollment_records_of_a_destination_with_one_control_record_keep_the_connection_prefix_literal()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false, dstPrefix: "a*b?[x]:");

        var names = kit.Placement.EnrollmentRecordNames("g1");

        names.Should().Equal(
            "a*b?[x]:lib:mg:{g1}:state",
            "a*b?[x]:lib:mg:ctl:g1",
            "a*b?[x]:lib:mg:{g1}:state:enrollment",
            "p:lib:mg:ctl:g1:enrollment");
    }

    [Fact]
    public void The_finished_key_move_reader_names_the_enrollment_records_of_the_placement()
    {
        var kit = new Kit("p:", srcCluster: false, dstCluster: false);
        var reader = new FinishedFormatMoveReader(kit.Views, null!, kit.Placement);

        reader.EnrollmentRecordNames("g1").Should().Equal(kit.Placement.EnrollmentRecordNames("g1"));
    }
    private static SideCapabilities CreateCapabilities(bool slotEnforced = false) => new([Master], ScanMode.PerShard, slotEnforced, [], []);

    private sealed class Kit
    {
        public Kit(string prefix, bool srcCluster, bool dstCluster, SideCapabilities? srcCapabilities = null, SideCapabilities? dstCapabilities = null, string dstPrefix = "")
        {
            Src = Database();
            Dst = Database();
            Views = MoveViews.Create(Src, Dst, prefix, dstPrefix);
            Placement = new MovePlacement(Views, App, Library, srcCapabilities ?? CreateCapabilities(), dstCapabilities ?? CreateCapabilities(), dstCluster, srcCluster);
        }

        public IDatabase Src { get; }

        public IDatabase Dst { get; }

        public MoveViews Views { get; }

        public MovePlacement Placement { get; }

        private static IDatabase Database()
        {
            var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, _) =>
                method.Name.StartsWith("add_", StringComparison.Ordinal) || method.Name.StartsWith("remove_", StringComparison.Ordinal) ? null : throw new NotSupportedException(method.Name));
            return InterceptingProxy.Wrap<IDatabase>(null!, (method, _) => method.Name == "get_Multiplexer" ? mux : throw new NotSupportedException(method.Name));
        }
    }
}
