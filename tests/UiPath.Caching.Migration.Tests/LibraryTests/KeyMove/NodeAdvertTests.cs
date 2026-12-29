using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The token grammar as the node writes it and the leader reads it.
public class NodeAdvertTests
{
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly FakeStateReader _reader = new();

    [Fact]
    public void The_identity_token_round_trips_with_its_state_and_direction_and_a_node_with_no_ack_advertises_at_0()
    {
        var token = NodeAdvert.Identity(Group, new AckedIdentity(12, "ab", "S3", "rev"));
        var advert = new NodeAdvert("n", TimeSpan.Zero, [token]);

        token.Should().Be("g1@12:ab:S3r");
        advert.IdentityOf(Group).Should().Be(new AdvertIdentity(12, "ab", "S3", "rev"));
        NodeAdvert.Identity(Group, null).Should().Be("g1@0");
        new NodeAdvert("n", TimeSpan.Zero, ["g1@0"]).IdentityOf(Group).Should().BeNull();
        new NodeAdvert("n", TimeSpan.Zero, []).IdentityOf(Group).Should().BeNull();
    }

    [Fact]
    public void An_ack_is_the_exact_ep_and_id_of_the_state_and_malformed_tokens_are_no_ack()
    {
        var state = State("S2", ep: 7);

        Advert("n", acks: state).Acknowledges(Group, state).Should().BeTrue();
        Advert("n", acks: state).Acknowledges(Group, state with { Id = "other" }).Should().BeFalse();
        new NodeAdvert("n", TimeSpan.Zero, ["g1@x:y"]).IdentityOf(Group).Should().BeNull();
        new NodeAdvert("n", TimeSpan.Zero, ["g1@7:id7:S"]).IdentityOf(Group).Should().BeNull();
    }

    [Fact]
    public void The_other_tokens_are_read_per_group_and_a_group_whose_name_prefixes_another_is_not_confused()
    {
        var advert = new NodeAdvert("n", TimeSpan.Zero, ["km", "km_floor", "km_readers=g1", "km_readers=g10", "kmg=g1", "cut=g1", "ca=g1:b,a", "fl=g1:4", "pi=g1:2", "rc=g1:9", "ctlq", "byp", "snap=3", "ap=app", "fl=g10:1"]);

        advert.Should().Match<NodeAdvert>(a => a.HasKm && a.Lists("g1") && a.CutOver("g1") && a.FlagOf("g1") == 4 && a.PromotionUnits("g1") == 2 && a.Recycled("g1") == 9 && a.Suspects && a.Bypasses && a.SnapshotSeconds == 3 && a.Scope == "app");
        advert.MeetsReleaseFloor.Should().BeTrue();
        advert.HasInPlaceReaders("g1").Should().BeTrue();
        advert.HasInPlaceReaders("g10").Should().BeTrue();
        advert.HasInPlaceReaders("g").Should().BeFalse();
        advert.CachesOf("g1").Should().Equal("a", "b");
        advert.FlagOf("g10").Should().Be(1);
        advert.FlagOf("g").Should().BeNull();
        advert.Lists("g2").Should().BeFalse();
        advert.CachesOf("g2").Should().BeNull();
    }

    [Fact]
    public void A_group_name_that_holds_a_colon_is_read_with_its_own_prefix()
    {
        var advert = new NodeAdvert("n", TimeSpan.Zero, ["fl=a:b:3", "ca=a:b:x,y"]);

        advert.FlagOf("a:b").Should().Be(3);
        advert.CachesOf("a:b").Should().Equal("x", "y");
        advert.FlagOf("a").Should().BeNull();
    }

    [Fact]
    public async Task The_node_advertises_the_floor_and_each_relevant_groups_readers_alongside_its_stage_facts()
    {
        var gate = new EpochGate();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true), new GroupRegistration("quiet", false, false)]);
        _reader.State = FakeStateReader.Record("S3", 6, "ab", nPop: 1);
        await monitor.StepAsync(Group, CancellationToken.None);
        var source = new Flags(4);
        var poller = new StageFlagPoller(source, _ => true, new KeyMoveStateOptions(), _time);
        await poller.StepAsync(Group, CancellationToken.None);
        new AckCoordinator(monitor, gate, new StageDriverOptions(), _time).Tick(Group);
        gate.Enter(Group, promotion: true);
        var tokens = new KeyMoveAdvertTokens([new GroupRegistration(Group, false, true), new GroupRegistration("quiet", false, false)], _ => ["b", "a"], poller, monitor, gate, monitor, _ => 6);

        var list = new List<string>();
        tokens.AddTo(list);

        list.Should().Equal("km", "kmb", "km_floor", "im_claim", "im_lsb", "im_rfl", "kmg=g1", "km_readers=g1", "ca=g1:a,b", "fl=g1:4", "g1@6:ab:S3f", "pi=g1:1", "rc=g1:6", "snap=0");
    }

    // A state that was rolled back takes the acknowledgement away, and with it the only sign of how far the node went.
    [Fact]
    public async Task A_node_that_took_its_acknowledgement_back_still_advertises_the_last_durable_epoch_it_acted_on()
    {
        var gate = new EpochGate();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true)]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);
        var tokens = new KeyMoveAdvertTokens([new GroupRegistration(Group, false, true)], _ => ["a"], poller, monitor, gate, monitor);
        _reader.State = FakeStateReader.Record("S3", 6, "ab", nPop: 1);
        await monitor.StepAsync(Group, CancellationToken.None);
        new AckCoordinator(monitor, gate, new StageDriverOptions(), _time).Tick(Group);
        Tokens().Should().Contain("g1@6:ab:S3f").And.NotContain(token => token.StartsWith("ld=", StringComparison.Ordinal), "the identity tells it");

        _reader.State = FakeStateReader.Record("S2", 5, "aa");
        await monitor.StepAsync(Group, CancellationToken.None);

        Tokens().Should().Contain("g1@0").And.Contain("ld=g1:6");
        new NodeAdvert("n", TimeSpan.Zero, Tokens()).LastDurableOf(Group).Should().Be(6);
        new NodeAdvert("n", TimeSpan.Zero, ["ld=g1:x"]).LastDurableOf(Group).Should().BeNull();
        new NodeAdvert("n", TimeSpan.Zero, ["ld=g10:6"]).LastDurableOf(Group).Should().BeNull();

        List<string> Tokens()
        {
            var list = new List<string>();
            tokens.AddTo(list);
            return list;
        }
    }

    [Fact]
    public void A_pod_that_has_not_read_the_flag_advertises_no_fl_and_one_not_acknowledging_advertises_at_0()
    {
        var gate = new EpochGate();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true)]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);
        var tokens = new KeyMoveAdvertTokens([new GroupRegistration(Group, false, true)], _ => ["a"], poller, monitor, gate, monitor);

        var list = new List<string>();
        tokens.AddTo(list);

        list.Should().Equal("km", "kmb", "km_floor", "im_claim", "im_lsb", "im_rfl", "kmg=g1", "km_readers=g1", "ca=g1:a", "g1@0", "pi=g1:0");
    }

    [Fact]
    public void A_node_with_factory_caches_lists_their_prefixes_in_the_cache_set_so_an_earlier_build_sees_a_set_no_state_holds()
    {
        var registration = new GroupRegistration(Group, false, true, InstanceMove: true);
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([registration]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);
        var id = NodeAdvert.FactoryCachePrefixId(["lib:units:"])!;
        var tokens = new KeyMoveAdvertTokens([registration], _ => ["a"], poller, monitor, new EpochGate(), monitor, factoryCachePrefixId: id);

        var list = new List<string>();
        tokens.AddTo(list);
        var advert = new NodeAdvert("n", TimeSpan.Zero, list);

        advert.CachesOf(Group).Should().Equal(["a"], "this build reads the entry apart from the caches");
        advert.FactoryCachePrefixIdOf(Group).Should().Be(id);

        // An earlier build reads every entry of the list as a cache: the state holds only "a", so its start.cache_set check fails, and the entry is no valid cache name, so its drift repair never adopts it.
        var earlier = list.Single(token => token.StartsWith("ca=" + Group + ":", StringComparison.Ordinal))[(Group.Length + 4)..].Split(',').Order(StringComparer.Ordinal).ToArray();
        earlier.Should().NotEqual(["a"]);
        earlier.Should().Contain(name => !MoveKeyNames.IsValidName(name));
    }

    [Fact]
    public void A_node_with_no_factory_cache_and_a_group_outside_an_instance_move_list_no_prefix_entry()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true)]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);

        var list = new List<string>();
        new KeyMoveAdvertTokens([new GroupRegistration(Group, false, true)], _ => ["a"], poller, monitor, new EpochGate(), monitor, factoryCachePrefixId: NodeAdvert.FactoryCachePrefixId(["lib:units:"])).AddTo(list);

        list.Should().Contain("ca=g1:a");
        new NodeAdvert("n", TimeSpan.Zero, list).FactoryCachePrefixIdOf(Group).Should().BeNull();
    }

    [Theory]
    [InlineData(new[] { "lib:units:" }, new[] { "lib:units:", "lib:units:" }, null)]
    [InlineData(new[] { "lib:units:" }, new[] { "lib:units:", "" }, "n2")]
    [InlineData(new[] { "lib:units:" }, new[] { "lib:units:", "lib:teams:" }, "n2")]
    [InlineData(new string[0], new[] { "", "lib:units:" }, "n2")]
    [InlineData(new string[0], new[] { "", "" }, null)]
    public void The_start_refuses_a_fleet_whose_nodes_advertise_other_prefixes_than_the_leaders_or_none(string[] own, string[] advertised, string? refused)
    {
        var settings = new InstanceMoveGateSettings { AllowedKeyPrefixes = own };
        var fresh = advertised.Select((prefix, i) => new NodeAdvert("n" + (i + 1), TimeSpan.Zero, [prefix.Length == 0 ? "ca=g1:a" : "ca=g1:a," + NodeAdvert.FactoryCachePrefixId([prefix])])).ToList();

        var failure = InstanceGateInputs.PrefixFleetRefusal(settings, Group, fresh);

        if (refused is null)
        {
            failure.Should().BeNull();
        }
        else
        {
            failure.Should().Be(new GateFailure(KeyMoveGateIds.StartAllowedKey, "prefix_fleet:" + refused));
        }
    }

    [Fact]
    public void A_node_that_never_knew_a_state_of_an_instance_group_advertises_it_apart_from_one_that_withdrew_its_identity()
    {
        var registration = new GroupRegistration(Group, false, true, InstanceMove: true);
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([registration]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);
        var tokens = new KeyMoveAdvertTokens([registration], _ => ["a"], poller, monitor, new EpochGate(), monitor);

        var list = new List<string>();
        tokens.AddTo(list);

        list.Should().Contain(NodeAdvert.NoState(Group)).And.NotContain("g1@0");
        var advert = new NodeAdvert("n", TimeSpan.Zero, list);
        advert.KnowsNoState(Group).Should().BeTrue();
        advert.IdentityOf(Group).Should().BeNull("it acknowledges no identity either");
    }

    [Fact]
    public void A_node_advertises_its_caches_with_no_source_and_its_sets_on_the_new_side_only_when_it_has_some()
    {
        var gate = new EpochGate();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true)]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);
        KeyMoveAdvertTokens Tokens(IReadOnlyList<string> sourceless, IReadOnlyList<string> sets) =>
            new([new GroupRegistration(Group, false, true)], _ => ["a", "b", "q"], poller, monitor, gate, monitor, sourceless: _ => sourceless, newSideSets: _ => sets);

        var list = new List<string>();
        Tokens(["b", "a"], ["q"]).AddTo(list);
        var plain = new List<string>();
        Tokens([], []).AddTo(plain);

        list.Should().Contain(["ns=g1:a,b", "sn=g1:q"]);
        var advert = new NodeAdvert("n", TimeSpan.Zero, list);
        advert.SourcelessOf(Group).Should().Equal("a", "b");
        advert.NewSideSetsOf(Group).Should().Equal("q");
        advert.SourcelessOf("g").Should().BeEmpty("a group whose name prefixes another is not confused");
        plain.Should().NotContain(t => t.StartsWith("ns=", StringComparison.Ordinal) || t.StartsWith("sn=", StringComparison.Ordinal));
        new NodeAdvert("old", TimeSpan.Zero, plain).NewSideSetsOf(Group).Should().BeEmpty("an older build keys the old side");
    }

    [Fact]
    public void A_view_above_5_reads_as_5() => new NodeAdvert("n", TimeSpan.Zero, ["fl=g1:9"]).FlagOf(Group).Should().Be(5);

    private sealed class Flags(int? value) : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult(value);
    }
}
