using Microsoft.Extensions.Configuration;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Negotiation;

public class FormatNegotiatorTests
{
    private static readonly string[] Binary = ["10"];

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly FakeValueSerializer _writer = new(0x10);
    private readonly FormatNegotiationOptions _options = new();

    [Fact]
    public void No_view_means_json()
    {
        var sut = Negotiator();

        sut.Allows(_writer).Should().BeFalse();
        sut.ObservationFailed();
        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void All_fresh_ads_list_format_gives_desired_once_the_hold_has_passed()
    {
        var sut = Negotiator();
        var view = View(Node("a", Binary), Node("b", Binary));

        sut.Observe(view);
        sut.Allows(_writer).Should().BeFalse("the node list has only just agreed");
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);

        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void One_ad_without_format_gives_json_immediately()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary), Node("b", Binary)));
        sut.Allows(_writer).Should().BeTrue();

        sut.Observe(View(Node("a", Binary), Node("b", Binary), Node("old", [])));

        sut.Allows(_writer).Should().BeFalse();
        _telemetry.Metrics.Should().Contain(m => m.Name == Metrics.FormatFallback && m.Properties!["reason"] == FormatNegotiator.ReasonMissingFormat);
    }

    [Fact]
    public void One_ad_without_format_blocks_even_when_the_rest_list_it()
    {
        var sut = Negotiator();

        Settle(sut, View(Node("a", Binary), Node("b", Binary), Node("old", ["json"])));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void The_upgrade_hold_defaults_to_an_hour()
    {
        new FormatNegotiationOptions().UpgradeHold.Should().Be(TimeSpan.FromHours(1));
    }

    [Fact]
    public void A_configured_hold_is_bound_from_configuration()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["FormatNegotiation:UpgradeHold"] = "00:20:00", ["FormatNegotiation:Mode"] = "Force" })
            .Build();
        var options = new RedisCacheOptions();

        configuration.Bind(options);

        options.FormatNegotiation.UpgradeHold.Should().Be(TimeSpan.FromMinutes(20));
        options.FormatNegotiation.Mode.Should().Be(FormatNegotiationMode.Force);
    }

    [Fact]
    public void The_negotiation_mode_is_auto_by_default_and_a_configuration_without_a_mode_keeps_it()
    {
        new RedisCacheOptions().FormatNegotiation.Mode.Should().Be(FormatNegotiationMode.Auto);
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["FormatNegotiation:UpgradeHold"] = "00:20:00" })
            .Build();
        var options = new RedisCacheOptions();

        configuration.Bind(options);

        options.FormatNegotiation.Mode.Should().Be(FormatNegotiationMode.Auto);
    }

    [Fact]
    public void No_upgrade_before_the_configured_hold_and_an_upgrade_after_it()
    {
        _options.UpgradeHold = TimeSpan.FromMinutes(20);
        var sut = Negotiator();
        var view = View(Node("a", Binary));

        sut.Observe(view);
        _clock.Advance(TimeSpan.FromMinutes(20) - TimeSpan.FromSeconds(1));
        sut.Observe(view);
        sut.Allows(_writer).Should().BeFalse();

        _clock.Advance(TimeSpan.FromSeconds(1));
        sut.Observe(view);
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_zero_hold_switches_at_once_and_a_negative_one_is_rejected()
    {
        _options.UpgradeHold = TimeSpan.Zero;
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary)));
        sut.Allows(_writer).Should().BeTrue();

        _options.UpgradeHold = TimeSpan.FromSeconds(-1);
        FluentActions.Invoking(() => Negotiator()).Should().Throw<InvalidOperationException>().WithMessage("*UpgradeHold*negative*");
    }

    [Fact]
    public void Upgrade_waits_for_hold_since_the_last_node_joined()
    {
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary)));
        _clock.Advance(_options.UpgradeHold - TimeSpan.FromSeconds(1));

        // A node joins late in the hold: the clock starts again.
        sut.Observe(View(Node("a", Binary), Node("b", Binary)));
        _clock.Advance(TimeSpan.FromSeconds(30));
        sut.Observe(View(Node("a", Binary), Node("b", Binary)));
        sut.Allows(_writer).Should().BeFalse();

        _clock.Advance(_options.UpgradeHold);
        sut.Observe(View(Node("a", Binary), Node("b", Binary)));
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_node_that_leaves_never_resets_the_hold()
    {
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary), Node("b", Binary)));
        _clock.Advance(_options.UpgradeHold - TimeSpan.FromSeconds(1));

        sut.Observe(View(Node("a", Binary)));
        _clock.Advance(TimeSpan.FromSeconds(2));
        sut.Observe(View(Node("a", Binary)));

        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_node_that_restarts_under_the_same_id_is_a_join()
    {
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary, instance: "first")));
        _clock.Advance(_options.UpgradeHold - TimeSpan.FromSeconds(1));

        sut.Observe(View(Node("a", Binary, instance: "second")));
        _clock.Advance(TimeSpan.FromSeconds(2));
        sut.Observe(View(Node("a", Binary, instance: "second")));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void A_blocker_resets_the_hold()
    {
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary)));
        _clock.Advance(_options.UpgradeHold - TimeSpan.FromSeconds(1));
        sut.Observe(View([Node("a", Binary)], ["legacy"]));
        _clock.Advance(TimeSpan.FromSeconds(10));

        sut.Observe(View(Node("a", Binary)));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void Redis_failure_keeps_decision_until_max_view_age_then_json()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary)));

        _clock.Advance(_options.MaxViewAge - TimeSpan.FromSeconds(1));
        sut.ObservationFailed();
        sut.Allows(_writer).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(2));
        sut.ObservationFailed();
        sut.Allows(_writer).Should().BeFalse();
        _telemetry.Metrics.Should().Contain(m => m.Name == Metrics.FormatFallback && m.Properties!["reason"] == FormatNegotiator.ReasonViewStale);
    }

    [Fact]
    public void A_view_that_stops_refreshing_without_failing_decays_to_json_on_its_own()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary)));
        sut.Allows(_writer).Should().BeTrue();

        _clock.Advance(_options.MaxViewAge + TimeSpan.FromSeconds(1));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void After_an_outage_the_decision_is_kept_while_peers_advertise_again_and_then_judged()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary), Node("b", Binary)));
        _clock.Advance(TimeSpan.FromSeconds(60));
        sut.ObservationFailed();

        // Redis is back but nobody has advertised yet, and the consumers read nothing meanwhile.
        sut.Observe(View([], ["b"]));
        sut.Allows(_writer).Should().BeTrue("peers get two advertise intervals to say what they read");
        sut.Observe(View([Node("a", Binary)], ["b"]));
        sut.Allows(_writer).Should().BeTrue();

        _clock.Advance(TimeSpan.FromTicks(_options.AdvertiseInterval.Ticks * 2));
        sut.Observe(View([Node("a", Binary)], ["b"]));

        sut.Allows(_writer).Should().BeFalse("a node still unaccounted for once the grace is over");
    }

    [Fact]
    public void After_an_outage_a_fresh_ad_without_the_format_still_stops_the_writes_at_once()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary)));
        _clock.Advance(TimeSpan.FromSeconds(60));
        sut.ObservationFailed();

        sut.Observe(View(Node("a", Binary), Node("old", [])));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void After_an_outage_a_view_with_both_an_unaccounted_group_and_an_ad_lacking_the_format_goes_json_at_once()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary), Node("b", Binary)));
        _clock.Advance(TimeSpan.FromSeconds(60));
        sut.ObservationFailed();

        sut.Observe(View([Node("a", Binary), Node("old", [])], ["b"]));

        sut.Allows(_writer).Should().BeFalse("the grace excuses silence, not an advertisement that says no");
        _telemetry.Metrics.Should().Contain(m => m.Name == Metrics.FormatFallback && m.Properties!["reason"] == FormatNegotiator.ReasonMissingFormat);
    }

    [Fact]
    public void A_peer_that_does_not_look_for_a_header_keeps_the_writer_on_json_even_for_a_policy_the_writer_knows()
    {
        var sut = Negotiator(policies: ["orders"], others: ["default"]);
        var peer = new Dictionary<string, IReadOnlyList<string>> { ["default"] = ["json", "nosniff"] };

        Settle(sut, View(Node("a", Binary), Node("raw-peer", Binary, peer)));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void A_pending_upgrade_does_not_survive_a_failed_read()
    {
        var sut = Negotiator();
        sut.Observe(View(Node("a", Binary)));
        _clock.Advance(_options.UpgradeHold - TimeSpan.FromSeconds(1));
        sut.ObservationFailed();
        _clock.Advance(TimeSpan.FromSeconds(5));

        sut.Observe(View(Node("a", Binary)));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void Strict_read_list_blocks_a_format_it_excludes()
    {
        var sut = Negotiator(policies: ["orders"]);
        var strict = new Dictionary<string, IReadOnlyList<string>> { ["orders"] = ["json"] };

        Settle(sut, View(Node("a", Binary), Node("b", Binary, strict)));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void Strict_read_list_of_a_policy_that_writes_something_else_does_not_block()
    {
        var sut = Negotiator(policies: ["orders"], others: ["users"]);
        var strict = new Dictionary<string, IReadOnlyList<string>> { ["users"] = ["json"] };

        Settle(sut, View(Node("a", Binary), Node("b", Binary, strict)));

        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void Strict_read_list_of_a_policy_this_node_does_not_know_blocks()
    {
        var sut = Negotiator(policies: ["orders"]);
        var strict = new Dictionary<string, IReadOnlyList<string>> { ["elsewhere"] = ["json"] };

        Settle(sut, View(Node("a", Binary), Node("b", Binary, strict)));

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void A_live_group_without_an_ad_blocks_unless_the_operator_attests()
    {
        var blocked = Negotiator();
        Settle(blocked, View([Node("a", Binary)], ["legacy"]));
        blocked.Allows(_writer).Should().BeFalse();

        _options.AssumeAllNodesCanRead = true;
        var attested = Negotiator();
        Settle(attested, View([Node("a", Binary)], ["legacy"]));
        attested.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void The_attestation_never_covers_an_ad_that_lacks_the_format()
    {
        _options.AssumeAllNodesCanRead = true;
        var sut = Negotiator();

        Settle(sut, View([Node("a", Binary), Node("old", ["json"])], ["legacy"]));
        sut.Allows(_writer).Should().BeFalse();

        var blind = Negotiator();
        Settle(blind, View([Node("a", Binary), Node("old", ["json"])], [], complete: false));
        blind.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void A_node_list_that_cannot_see_every_node_means_json_unless_the_operator_attests_and_the_hold_still_applies()
    {
        var blind = Negotiator();
        Settle(blind, View([Node("a", Binary)], [], complete: false));
        blind.Allows(_writer).Should().BeFalse();

        _options.AssumeAllNodesCanRead = true;
        var attested = Negotiator();
        var nobody = View([], [], complete: false);
        attested.Observe(nobody);
        attested.Allows(_writer).Should().BeFalse("the hold starts at the first decision");
        _clock.Advance(_options.UpgradeHold);
        attested.Observe(nobody);

        attested.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void An_ad_naming_no_node_is_not_a_view()
    {
        var sut = Negotiator();

        Settle(sut, View());

        sut.Allows(_writer).Should().BeFalse();
    }

    [Fact]
    public void Every_registered_serializer_is_decided_whatever_policy_asks_for_it()
    {
        var other = new FakeValueSerializer(0x11);
        var sut = new FormatNegotiator(
            [
                new DesiredWrite(_writer, Binary, ["orders"], []),
                new DesiredWrite(other, ["11"], [], ["orders"]),
            ],
            _options,
            _clock,
            _telemetry);
        var view = View(Node("a", ["10", "11"]), Node("b", ["10"]));

        Settle(sut, view);

        sut.Allows(_writer).Should().BeTrue();
        sut.Allows(other).Should().BeFalse("one node does not read 11");
        sut.Allows(new FakeValueSerializer(0x12)).Should().BeFalse("a serializer nobody registered is never allowed");
    }

    [Fact]
    public void A_decision_is_read_without_allocating()
    {
        var sut = Negotiator();
        Settle(sut, View(Node("a", Binary)));
        sut.Allows(_writer).Should().BeTrue();

        // Steady state: after a warm-up, so the JIT and tiering do not count, the best of a few passes allocates nothing.
        var best = long.MaxValue;
        for (var attempt = 0; attempt < 5; attempt++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 10_000; i++)
            {
                _ = sut.Allows(_writer);
            }

            best = Math.Min(best, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        best.Should().Be(0);
    }

    [Fact]
    public void A_closed_gate_holds_a_format_every_node_reads()
    {
        var gate = new FakeGate("not_ready");
        var sut = Negotiator(gate);

        Settle(sut, View(Node("a", Binary), Node("b", Binary)));

        sut.Allows(_writer).Should().BeFalse();
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.FormatFallback, "it was never written, so there is nothing to fall back from");
    }

    [Fact]
    public void An_open_gate_still_waits_out_the_hold_after_it_opens()
    {
        var gate = new FakeGate("not_ready");
        var sut = Negotiator(gate);
        var view = View(Node("a", Binary));
        Settle(sut, view);
        gate.Reason = null;

        sut.Observe(view);
        sut.Allows(_writer).Should().BeFalse("the hold starts when the gate opens");
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);

        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_gate_that_throws_counts_as_closed()
    {
        var gate = new FakeGate(null);
        var sut = Negotiator(gate);
        var view = View(Node("a", Binary));
        Settle(sut, view);
        sut.Allows(_writer).Should().BeTrue();

        gate.OnHold = () => throw new InvalidOperationException("gate broke");

        sut.Allows(_writer).Should().BeFalse();
        gate.OnHold = () => throw new InvalidOperationException("gate broke");
        sut.Observe(view);
        gate.OnHold = null;
        sut.Allows(_writer).Should().BeFalse("the closure stands until a view restarts the hold");
    }

    [Fact]
    public void A_gate_that_closes_stops_writes_at_once_without_a_new_view_and_reopening_restarts_the_hold()
    {
        var gate = new FakeGate(null);
        var sut = Negotiator(gate);
        var view = View(Node("a", Binary));
        Settle(sut, view);
        sut.Allows(_writer).Should().BeTrue();

        gate.Reason = "node_not_cut_over";

        sut.Allows(_writer).Should().BeFalse();
        sut.Observe(view);
        _telemetry.Metrics.Should().Contain(m => m.Name == Metrics.FormatFallback && m.Properties!["reason"] == FormatNegotiator.ReasonGated);
        gate.Reason = null;
        sut.Observe(view);
        sut.Allows(_writer).Should().BeFalse();
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_gate_that_closes_and_reopens_between_two_views_restarts_the_hold_when_the_next_view_arrives()
    {
        var gate = new FakeGate(null);
        var sut = Negotiator(gate);
        var view = View(Node("a", Binary));
        Settle(sut, view);
        sut.Allows(_writer).Should().BeTrue();

        gate.Reason = "node_not_cut_over";
        sut.Allows(_writer).Should().BeFalse();
        gate.Reason = null;

        sut.Allows(_writer).Should().BeFalse("the closure was seen, and only a view that waits out the hold lifts it");
        sut.Observe(view);
        sut.Allows(_writer).Should().BeFalse();
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_write_that_asks_while_a_view_restarts_the_hold_never_sees_the_old_decision_with_the_gate_open_again()
    {
        var gate = new FakeGate(null);
        var sut = Negotiator(gate);
        var view = View(Node("a", Binary));
        Settle(sut, view);
        sut.Allows(_writer).Should().BeTrue();
        gate.Reason = "node_not_cut_over";
        sut.Allows(_writer).Should().BeFalse();
        gate.Reason = null;
        var duringView = new List<bool>();
        gate.OnHold = () => duringView.Add(sut.Allows(_writer));

        sut.Observe(view);

        duringView.Should().NotBeEmpty("the view asks the gate while it builds the replacement snapshot").And.OnlyContain(allowed => !allowed, "the previous snapshot stays closed until the replacement is published");
        sut.Allows(_writer).Should().BeFalse();
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void A_decision_behind_an_open_gate_is_read_without_allocating()
    {
        var sut = Negotiator(new FakeGate(null));
        Settle(sut, View(Node("a", Binary)));
        sut.Allows(_writer).Should().BeTrue();

        var best = long.MaxValue;
        for (var attempt = 0; attempt < 5; attempt++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 10_000; i++)
            {
                _ = sut.Allows(_writer);
            }

            best = Math.Min(best, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        best.Should().Be(0);
    }

    [Fact]
    public void The_slot_opens_when_every_node_advertises_frame1_and_the_hold_has_passed()
    {
        var sut = FrameNegotiator();
        var view = View(FrameNode("a"), FrameNode("b"));

        sut.Observe(view);
        sut.WritesFrames.Should().BeFalse();
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);
        sut.WritesFrames.Should().BeTrue();
    }

    [Fact]
    public void A_node_that_advertises_without_frame1_blocks_the_slot_even_when_attested()
    {
        _options.AssumeAllNodesCanRead = true;
        var sut = FrameNegotiator();

        Settle(sut, View(FrameNode("a"), Node("older", Binary)));

        sut.WritesFrames.Should().BeFalse();
        sut.Allows(_writer).Should().BeTrue();
    }

    [Fact]
    public void An_older_node_that_advertises_0E_for_its_own_serializer_does_not_open_the_slot()
    {
        var sut = FrameNegotiator();

        Settle(sut, View(FrameNode("a"), Node("older", ["0E"])));

        sut.WritesFrames.Should().BeFalse();
    }

    [Theory]
    [InlineData(false, FormatNegotiator.ReasonUnaccountedGroup)]
    [InlineData(true, FormatNegotiator.ReasonUnaccountedSubscriber)]
    public void A_node_the_transport_shows_that_advertises_nothing_blocks_the_frame_slot_even_when_attested(
        bool pubSub, string reason)
    {
        _options.AssumeAllNodesCanRead = true;
        var sut = FrameNegotiator();
        var view = View(FrameNode("a"));
        Settle(sut, view);
        sut.WritesFrames.Should().BeTrue();

        sut.Observe(pubSub
            ? view with { Subscribers = new(true, true, false, 1, ["channel"]) }
            : view with { Blockers = ["older"] });

        sut.WritesFrames.Should().BeFalse();
        sut.Allows(_writer).Should().BeTrue();
        _telemetry.Metrics.Should().Contain(m => m.Name == Metrics.FormatFallback &&
            m.Properties!["kind"] == "frame" && m.Properties["reason"] == reason);
    }

    [Theory]
    [InlineData("no transport")]
    [InlineData("incomplete view")]
    [InlineData("uncountable subscribers")]
    public void The_attestation_opens_the_frame_slot_only_where_the_transport_shows_no_node(string scenario)
    {
        var view = scenario switch
        {
            "no transport" => new NodeListView([], [], false),
            "incomplete view" => View([FrameNode("a")], [], complete: false),
            _ => View(FrameNode("a")) with { Subscribers = SubscriberReading.Unknown },
        };
        var sut = FrameNegotiator();
        Settle(sut, view);
        sut.WritesFrames.Should().BeFalse();

        _options.AssumeAllNodesCanRead = true;
        Settle(sut, view);
        sut.WritesFrames.Should().BeTrue();
    }

    [Fact]
    public void A_node_that_joins_without_frame1_closes_the_slot_again()
    {
        var sut = FrameNegotiator();
        Settle(sut, View(FrameNode("a")));
        sut.WritesFrames.Should().BeTrue();

        sut.Observe(View(FrameNode("a"), Node("joined", [])));

        sut.WritesFrames.Should().BeFalse();
    }

    [Fact]
    public void A_key_move_hold_closes_the_frame_slot()
    {
        var gate = new FakeGate(null);
        var sut = FrameNegotiator(gate);
        var view = View(FrameNode("a"));
        Settle(sut, view);
        sut.WritesFrames.Should().BeTrue();

        gate.Reason = "key move";
        sut.WritesFrames.Should().BeFalse();
        gate.Reason = null;
        sut.WritesFrames.Should().BeFalse();
        Settle(sut, view);
        sut.WritesFrames.Should().BeTrue();
    }

    [Fact]
    public void A_frame_view_that_stops_refreshing_decays_to_no_frames_on_its_own()
    {
        var sut = FrameNegotiator();
        Settle(sut, View(FrameNode("a")));
        sut.WritesFrames.Should().BeTrue();

        _clock.Advance(_options.MaxViewAge);
        sut.WritesFrames.Should().BeTrue("a view as old as MaxViewAge still counts");
        _clock.Advance(TimeSpan.FromSeconds(1));

        sut.WritesFrames.Should().BeFalse();
    }

    [Fact]
    public void After_an_outage_the_frame_slot_stays_open_while_peers_advertise_again_and_then_closes()
    {
        var sut = FrameNegotiator();
        Settle(sut, View(FrameNode("a"), FrameNode("b")));
        _clock.Advance(TimeSpan.FromSeconds(60));
        sut.ObservationFailed();

        sut.Observe(View([], ["b"]));
        sut.WritesFrames.Should().BeTrue("peers get two advertise intervals to say what they read");
        sut.Observe(View([FrameNode("a")], ["b"]));
        sut.WritesFrames.Should().BeTrue();

        _clock.Advance(TimeSpan.FromTicks(_options.AdvertiseInterval.Ticks * 2));
        sut.Observe(View([FrameNode("a")], ["b"]));

        sut.WritesFrames.Should().BeFalse("a node still unaccounted for once the grace is over");
    }

    [Fact]
    public void The_fallback_metric_names_the_frame_slot()
    {
        var sut = FrameNegotiator();
        Settle(sut, View(FrameNode("a")));

        sut.Observe(View(FrameNode("a"), Node("joined", Binary)));

        _telemetry.Metrics.Should().ContainSingle(m => m.Name == Metrics.FormatFallback &&
            m.Properties!["kind"] == "frame" && m.Properties["reason"] == FormatNegotiator.ReasonMissingFormat);
    }

    [Fact]
    public void Precise_frames_require_explicit_reader_support_without_blocking_ordinary_frames()
    {
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame]);
        var frames = (IEntryFrameWrites)sut;
        Settle(sut, View(FrameNode("legacy")));
        frames.Allowed.Should().BeTrue();
        frames.PreciseAllowed.Should().BeFalse();

        var current = Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame]);
        Settle(sut, View(current));
        frames.PreciseAllowed.Should().BeTrue();
        frames.WithPreciseFrameWrite(precise => precise).Should().BeTrue();

        sut.Observe(View(current, FrameNode("legacy")));
        frames.WithPreciseFrameWrite(precise => precise).Should().BeFalse();
        frames.PreciseAllowed.Should().BeFalse();
        frames.Allowed.Should().BeTrue();
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.FormatFallback);
    }

    [Fact]
    public void Stamps_need_every_node_to_read_them_and_a_clock_known_to_be_close_to_the_servers()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var log = new RecordedLogger();
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            log,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: stamps);
        var frames = (IEntryFrameWrites)sut;
        var unstamped = 0;
        sut.OnUnstampedWrite = () => unstamped++;
        var current = Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame]);
        Settle(sut, View(current));

        frames.WriteStampNow().Should().Be(0, "no sample yet counts as above the cut");

        stamps.Observe(stamps.Now() + 5_000, stamps.Now(), stamps.Now());
        frames.WriteStampNow().Should().Be(0, "an offset above the cut");
        unstamped.Should().Be(2, "each write that goes out with no stamp is reported");
        log.Records.Count(r => r.Message.Contains("writes no stamps", StringComparison.Ordinal)).Should().Be(1, "and said once");

        stamps.Observe(stamps.Now() + 400, stamps.Now(), stamps.Now());
        frames.WriteStampNow().Should().Be(stamps.Now());

        sut.Observe(View(current, FrameNode("legacy")));
        frames.WriteStampNow().Should().Be(0, "a node that does not read flag 32 closes the gate");
        frames.Allowed.Should().BeTrue("ordinary frames stay open");
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.FormatFallback);
    }

    [Fact]
    public void An_unstamped_write_is_logged_once_for_a_cause_that_stays_and_never_for_the_rollout()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var log = new RecordedLogger();
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            log,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: stamps);
        var frames = (IEntryFrameWrites)sut;
        var unstamped = 0;
        sut.OnUnstampedWrite = () => unstamped++;
        var current = Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame]);
        int Said() => log.Records.Count(r => r.Message.Contains("writes no stamps", StringComparison.Ordinal));

        frames.WriteStampNow().Should().Be(0, "the clock has no sample yet");
        stamps.Observe(stamps.Now(), stamps.Now(), stamps.Now());
        sut.Observe(View(current));
        frames.WriteStampNow().Should().Be(0, "the upgrade hold has not passed");
        unstamped.Should().Be(2, "each is reported");
        Said().Should().Be(0, "the no-sample state and the upgrade hold are the rollout");

        _clock.Advance(_options.UpgradeHold);
        sut.Observe(View(current));
        stamps.Observe(stamps.Now(), stamps.Now(), stamps.Now());
        frames.WriteStampNow().Should().Be(stamps.Now());

        sut.Observe(View(current, FrameNode("legacy")));
        frames.WriteStampNow().Should().Be(0);
        frames.WriteStampNow().Should().Be(0);

        unstamped.Should().Be(4);
        Said().Should().Be(1, "a node that does not read stamps is a cause that stays, and is said once");
    }

    [Fact]
    public void The_stamp_gate_follows_the_nodes_that_read_stamps_and_is_closed_without_a_clock()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        FormatNegotiator Build(WriteStampClock? clock) => new(
            [],
            _options,
            _clock,
            _telemetry,
            new RecordedLogger(),
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: clock);
        var current = Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame]);
        var sut = Build(stamps);
        var frames = (IEntryFrameWrites)sut;
        Settle(sut, View(current));

        frames.StampAllowed.Should().BeTrue("every node reads stamps");

        sut.Observe(View(current, FrameNode("legacy")));
        frames.StampAllowed.Should().BeFalse("a node that does not read flag 32 closes it");
        frames.Allowed.Should().BeTrue("ordinary frames stay open");

        var bare = Build(null);
        Settle(bare, View(current));
        ((IEntryFrameWrites)bare).StampAllowed.Should().BeFalse("with no clock the node does not stamp");
    }

    [Fact]
    public void A_sample_older_than_the_age_limit_is_no_cause_to_warn_about()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));
        var log = new RecordedLogger();
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            log,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: stamps);
        var frames = (IEntryFrameWrites)sut;
        Settle(sut, View(Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame])));
        stamps.Observe(stamps.Now(), stamps.Now(), stamps.Now());
        _clock.Advance(TimeSpan.FromMinutes(2));

        frames.WriteStampNow().Should().Be(0, "the sample is older than the limit");

        log.Records.Should().NotContain(r => r.Message.Contains("writes no stamps", StringComparison.Ordinal), "an old sample is a pause in the ticks, which a tick ends");
    }

    [Fact]
    public void A_server_that_refused_the_node_list_scripts_is_named_as_the_cause_when_a_write_goes_out_unstamped()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var log = new RecordedLogger();
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            log,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: stamps);
        var frames = (IEntryFrameWrites)sut;
        Settle(sut, View(Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame])));
        stamps.NoteScriptsRefused();

        frames.WriteStampNow().Should().Be(0);

        log.Records.Should().ContainSingle(r => r.Message.Contains("refused the node list scripts", StringComparison.Ordinal));
    }

    [Fact]
    public void A_replay_is_open_only_while_every_node_leaves_a_stamped_tombstone_and_the_list_is_whole()
    {
        var token = NodeAdvertisement.RemovalStamp(30_000);
        FormatNegotiator Build(string? removal) => new(
            [],
            _options,
            _clock,
            _telemetry,
            frameTokens: [NodeAdvertisement.Frame1],
            removalToken: removal);
        var frames = (IEntryFrameWrites)Build(token);
        var sut = (FormatNegotiator)frames;
        var ready = Node("ready", [NodeAdvertisement.Frame1, token]);
        var silent = Node("silent", [NodeAdvertisement.Frame1]);

        frames.ReplayView.Should().Be(ReplayView.None, "no view yet");
        sut.Observe(View(ready));
        frames.ReplayView.Should().Be(new ReplayView(ReplayVerdict.Open, 1));
        sut.Observe(View(ready, silent));
        frames.ReplayView.Should().Be(new ReplayView(ReplayVerdict.Drop, 2), "a node that deletes outright could lose a removal to a replay");
        sut.Observe(View([ready], ["blocker"]));
        frames.ReplayView.Should().Be(new ReplayView(ReplayVerdict.Hold, 3));
        sut.Observe(View([ready], [], complete: false));
        frames.ReplayView.Should().Be(new ReplayView(ReplayVerdict.Hold, 4), "a list that may miss a node says nothing");

        var none = (IEntryFrameWrites)Build(null);
        ((FormatNegotiator)none).Observe(View(ready));
        none.ReplayView.Verdict.Should().Be(ReplayVerdict.Hold, "a node with no stamped removal cannot vouch for its own");
    }

    [Fact]
    public void A_note_takes_the_last_sample_within_the_cut_whatever_its_age_and_a_stored_write_does_not()
    {
        var stamps = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));
        var sut = new FormatNegotiator(
            [],
            _options,
            _clock,
            _telemetry,
            frameTokens: [NodeAdvertisement.Frame1],
            preciseFrameTokens: [NodeAdvertisement.PreciseFrame],
            stampFrameTokens: [NodeAdvertisement.StampFrame],
            stampClock: stamps);
        var frames = (IEntryFrameWrites)sut;
        var unstamped = 0;
        sut.OnUnstampedWrite = () => unstamped++;
        var current = Node("current", [NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame]);
        Settle(sut, View(current));

        frames.NoteStampNow().Should().Be(0, "no sample has been taken");

        stamps.Observe(stamps.Now(), stamps.Now(), stamps.Now());
        _clock.Advance(TimeSpan.FromSeconds(60));
        sut.Observe(View(current));
        frames.WriteStampNow().Should().Be(0, "a stored write needs a sample younger than the age limit");
        frames.NoteStampNow().Should().Be(stamps.Now(), "a note made 60 seconds into an outage still has the last sample, which was within the cut");
        unstamped.Should().Be(1, "a note is not a write that went out without a stamp");

        stamps.Observe(stamps.Now() + 5_000, stamps.Now(), stamps.Now());
        frames.NoteStampNow().Should().Be(0, "the newest sample is above the cut");
    }

    [Fact]
    public void An_attested_list_with_a_blocker_or_a_subscriber_count_that_does_not_add_up_holds_a_replay()
    {
        _options.AssumeAllNodesCanRead = true;
        var token = NodeAdvertisement.RemovalStamp(30_000);
        var sut = new FormatNegotiator([], _options, _clock, _telemetry, frameTokens: [NodeAdvertisement.Frame1], removalToken: token);
        var frames = (IEntryFrameWrites)sut;
        var ready = Node("ready", [NodeAdvertisement.Frame1, token]);
        var counted = new SubscriberReading(true, false, true, 0, []);

        sut.Observe(View(ready) with { Subscribers = counted });
        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Open);
        sut.Observe(View([ready], ["blocker"]));
        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Hold, "the attestation does not vouch for a blocker");
        sut.Observe(View(ready) with { Subscribers = SubscriberReading.Unknown });
        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Hold, "uncountable subscribers may include a node that deletes outright");
        sut.Observe(View(ready) with { Subscribers = counted with { Unaccounted = true } });
        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Hold);
        sut.Observe(View(ready) with { Subscribers = counted with { Settled = false } });
        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Hold);
    }

    [Fact]
    public void A_node_with_another_grace_makes_a_replay_drop()
    {
        var token = NodeAdvertisement.RemovalStamp(30_000);
        var sut = new FormatNegotiator([], _options, _clock, _telemetry, frameTokens: [NodeAdvertisement.Frame1], removalToken: token);
        var frames = (IEntryFrameWrites)sut;

        sut.Observe(View(Node("ready", [NodeAdvertisement.Frame1, token]), Node("longer", [NodeAdvertisement.Frame1, NodeAdvertisement.RemovalStamp(60_000)])));

        frames.ReplayView.Verdict.Should().Be(ReplayVerdict.Drop, "its tombstone may be gone before this node's replay arrives");
    }

    [Fact]
    public void A_handler_of_a_view_runs_until_its_handle_is_disposed()
    {
        var sut = new FormatNegotiator([], _options, _clock, _telemetry, frameTokens: [NodeAdvertisement.Frame1]);
        var frames = (IEntryFrameWrites)sut;
        var seen = 0;
        var first = frames.OnView(() => seen++);
        var second = frames.OnView(() => seen += 10);

        sut.Observe(View(FrameNode("a")));
        first.Dispose();
        sut.Observe(View(FrameNode("a")));
        second.Dispose();
        sut.Observe(View(FrameNode("a")));

        seen.Should().Be(1 + 10 + 10);
    }

    private static (string Id, NodeAdvertisement Ad) FrameNode(string id) =>
        Node(id, ["10", NodeAdvertisement.Frame1], new Dictionary<string, IReadOnlyList<string>> { ["plain"] = ["json", "10"] });

    private static (string Id, NodeAdvertisement Ad) Node(string id, string[] formats, IReadOnlyDictionary<string, IReadOnlyList<string>>? strict = null, string? instance = null) =>
        (id, new("3.2.0", instance ?? id, ["json", .. formats], strict ?? new Dictionary<string, IReadOnlyList<string>>()));

    private static NodeListView View(params (string Id, NodeAdvertisement Ad)[] nodes) => View(nodes, [], true);

    private static NodeListView View((string Id, NodeAdvertisement Ad)[] nodes, string[] blockers, bool complete = true) =>
        new([.. nodes.Select(n => new StoredAdvertisement(n.Id, n.Ad, TimeSpan.Zero))], blockers, complete);

    private FormatNegotiator FrameNegotiator(IFormatWriteGate? gate = null) =>
        new(
            [new DesiredWrite(_writer, Binary, ["default"], [])],
            _options,
            _clock,
            _telemetry,
            writeGate: gate,
            frameTokens: [NodeAdvertisement.Frame1]);

    private FormatNegotiator Negotiator(string[]? policies = null, string[]? others = null) =>
        new([new DesiredWrite(_writer, Binary, policies ?? ["default"], others ?? [])], _options, _clock, _telemetry);

    private FormatNegotiator Negotiator(IFormatWriteGate gate) =>
        new([new DesiredWrite(_writer, Binary, ["default"], [])], _options, _clock, _telemetry, writeGate: gate);

    private void Settle(FormatNegotiator sut, NodeListView view)
    {
        sut.Observe(view);
        _clock.Advance(_options.UpgradeHold);
        sut.Observe(view);
    }

    private sealed class FakeGate(string? reason) : IFormatWriteGate
    {
        public string? Reason { get; set; } = reason;

        /// <summary>Runs once, inside the next <see cref="Hold"/>, to let a reader in while a view is being applied.</summary>
        public Action? OnHold { get; set; }

        public string? Hold()
        {
            var callback = OnHold;
            OnHold = null;
            callback?.Invoke();
            return Reason;
        }
    }
}
