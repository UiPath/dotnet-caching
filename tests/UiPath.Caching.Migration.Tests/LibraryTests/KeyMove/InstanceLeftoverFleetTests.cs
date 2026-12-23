using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leftover caps decide what a start tolerates and what the close accepts, so every node must read the same ones. Each node advertises them and the leader refuses a start that sees a different value.
public class InstanceLeftoverFleetTests
{
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly FakeStateReader _reader = new();

    [Fact]
    public void A_node_that_tolerates_nothing_advertises_no_caps_so_it_looks_like_a_build_that_knows_none()
    {
        new InstanceMoveGateSettings().AdvertisedLeftoverCaps.Should().BeNull();
        new InstanceMoveGateSettings { RequireExpiry = false, LogKeyNames = true }.AdvertisedLeftoverCaps.Should().BeNull("with every cap at zero nothing is tolerated, whatever the other settings say");
    }

    [Theory]
    [InlineData(5, 0, 0, 0, true, "ik5/ip0/uk0/up0/rx1")]
    [InlineData(0, 2.5, 0, 0, true, "ik0/ip2.5/uk0/up0/rx1")]
    [InlineData(0, 0, 7, 0, true, "ik0/ip0/uk7/up0/rx1")]
    [InlineData(0, 0, 0, 1.25, false, "ik0/ip0/uk0/up1.25/rx0")]
    [InlineData(1, 10, 2, 20, true, "ik1/ip10/uk2/up20/rx1")]
    public void The_advertised_caps_name_the_four_caps_and_the_expiry_rule(long inPlaceKeys, double inPlacePercent, long unclaimedKeys, double unclaimedPercent, bool requireExpiry, string expected)
    {
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = inPlaceKeys, MaxInPlacePercent = (decimal)inPlacePercent, MaxUnclaimedKeys = unclaimedKeys, MaxUnclaimedPercent = (decimal)unclaimedPercent, RequireExpiry = requireExpiry };

        settings.AdvertisedLeftoverCaps.Should().Be(expected);
    }

    [Theory]
    [InlineData(null, "ik0/ip0/uk0/up0/rx1/fk*")]
    [InlineData(7L, "ik0/ip0/uk0/up0/rx1/fk7")]
    public void Accepting_foreign_keys_adds_the_limit_to_the_advertised_caps(long? limit, string expected)
    {
        new InstanceMoveGateSettings { AcceptForeignKeys = true, MaxForeignKeys = limit }.AdvertisedLeftoverCaps.Should().Be(expected);
    }

    [Fact]
    public void Nodes_that_differ_in_accepting_foreign_keys_or_in_their_limit_refuse_the_start()
    {
        var leader = new InstanceMoveGateSettings { MaxInPlaceKeys = 5, AcceptForeignKeys = true, MaxForeignKeys = 2 };

        foreach (var other in new[] { leader with { MaxForeignKeys = 3 }, leader with { MaxForeignKeys = null }, leader with { AcceptForeignKeys = false, MaxForeignKeys = null } })
        {
            InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("n1", leader.AdvertisedLeftoverCaps), Node("n2", other.AdvertisedLeftoverCaps)]).Should().NotBeNull();
        }
    }

    [Fact]
    public void The_same_percent_written_with_other_trailing_zeros_is_one_value_and_key_name_logging_is_no_part_of_it()
    {
        var plain = new InstanceMoveGateSettings { MaxInPlacePercent = 10m, MaxUnclaimedKeys = 3 };
        var padded = new InstanceMoveGateSettings { MaxInPlacePercent = 10.00m, MaxUnclaimedKeys = 3, LogKeyNames = true };

        padded.AdvertisedLeftoverCaps.Should().Be(plain.AdvertisedLeftoverCaps);
    }

    [Fact]
    public void The_leftover_caps_token_is_read_back_and_a_node_without_it_has_none()
    {
        new NodeAdvert("n", TimeSpan.Zero, ["km", "lc=ik1/ip0/uk0/up0/rx1", "snap=0"]).LeftoverCaps.Should().Be("ik1/ip0/uk0/up0/rx1");
        new NodeAdvert("n", TimeSpan.Zero, ["km", "snap=0"]).LeftoverCaps.Should().BeNull();
        new NodeAdvert("n", TimeSpan.Zero, []).LeftoverCaps.Should().BeNull();
    }

    [Fact]
    public void A_node_adds_the_leftover_caps_token_only_when_it_has_caps_so_the_tokens_of_a_node_that_tolerates_nothing_do_not_change()
    {
        var registration = new GroupRegistration(Group, false, true, InstanceMove: true);
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([registration]);
        var poller = new StageFlagPoller(new Flags(null), _ => true, new KeyMoveStateOptions(), _time);

        var without = new List<string>();
        new KeyMoveAdvertTokens([registration], _ => ["a"], poller, monitor, new EpochGate(), monitor).AddTo(without);
        var with = new List<string>();
        new KeyMoveAdvertTokens([registration], _ => ["a"], poller, monitor, new EpochGate(), monitor, leftoverCaps: "ik1/ip0/uk0/up0/rx1").AddTo(with);

        without.Should().NotContain(token => token.StartsWith(NodeAdvert.LeftoverCapsPrefix, StringComparison.Ordinal));
        with.Should().Contain("lc=ik1/ip0/uk0/up0/rx1");
        with.Where(token => !token.StartsWith(NodeAdvert.LeftoverCapsPrefix, StringComparison.Ordinal)).Should().Equal(without, "the caps are the only token that differs");
        new NodeAdvert("n", TimeSpan.Zero, with).LeftoverCaps.Should().Be("ik1/ip0/uk0/up0/rx1");
    }

    [Fact]
    public void Nodes_that_agree_on_the_caps_pass_the_start()
    {
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = 5, MaxUnclaimedPercent = 1 };
        var fresh = new[] { Node("n1", settings.AdvertisedLeftoverCaps), Node("n2", settings.AdvertisedLeftoverCaps), Node("n3", settings.AdvertisedLeftoverCaps) };

        InstanceGateInputs.LeftoverFleetRefusalOf(settings, fresh).Should().BeNull();
    }

    [Fact]
    public void Nodes_that_tolerate_nothing_pass_whether_they_advertise_no_caps_or_are_older_builds()
    {
        var fresh = new[] { Node("n1", null), Node("n2", null) };

        InstanceGateInputs.LeftoverFleetRefusalOf(new InstanceMoveGateSettings(), fresh).Should().BeNull("an older build that cannot advertise is the same as a node whose caps are all zero, so an existing move is unchanged");
        InstanceGateInputs.LeftoverFleetRefusalOf(new InstanceMoveGateSettings(), []).Should().BeNull();
    }

    [Fact]
    public void Two_nodes_that_advertise_different_caps_refuse_the_start_and_the_reason_lists_the_values_with_their_node_counts_and_no_node_name()
    {
        var leader = new InstanceMoveGateSettings { MaxInPlaceKeys = 5 };
        var other = new InstanceMoveGateSettings { MaxInPlaceKeys = 50 };
        var fresh = new[] { Node("secret-node-1", leader.AdvertisedLeftoverCaps), Node("secret-node-2", other.AdvertisedLeftoverCaps), Node("secret-node-3", other.AdvertisedLeftoverCaps) };

        var failure = InstanceGateInputs.LeftoverFleetRefusalOf(leader, fresh);

        failure.Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:ik5/ip0/uk0/up0/rx1*1|ik50/ip0/uk0/up0/rx1*2"));
        failure!.ToString().Should().Be("instance.fleet:leftover_caps_differ:ik5/ip0/uk0/up0/rx1*1|ik50/ip0/uk0/up0/rx1*2").And.NotContain("secret-node");
    }

    [Fact]
    public void A_difference_in_the_expiry_rule_or_in_one_of_the_unclaimed_caps_alone_is_a_difference()
    {
        var leader = new InstanceMoveGateSettings { MaxInPlaceKeys = 5, MaxUnclaimedKeys = 2 };

        InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("n1", leader.AdvertisedLeftoverCaps), Node("n2", (leader with { RequireExpiry = false }).AdvertisedLeftoverCaps)]).Should().NotBeNull();
        InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("n1", leader.AdvertisedLeftoverCaps), Node("n2", (leader with { MaxUnclaimedKeys = 3 }).AdvertisedLeftoverCaps)]).Should().NotBeNull();
        InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("n1", leader.AdvertisedLeftoverCaps), Node("n2", (leader with { MaxUnclaimedPercent = 0.5m }).AdvertisedLeftoverCaps)]).Should().NotBeNull();
        InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("n1", leader.AdvertisedLeftoverCaps), Node("n2", (leader with { LogKeyNames = true }).AdvertisedLeftoverCaps)]).Should().BeNull("the log setting changes no verdict");
    }

    [Fact]
    public void An_older_node_that_cannot_advertise_refuses_a_start_whose_leader_tolerates_leftovers()
    {
        var leader = new InstanceMoveGateSettings { MaxUnclaimedKeys = 1 };
        var fresh = new[] { Node("n1", leader.AdvertisedLeftoverCaps), Node("old", null) };

        InstanceGateInputs.LeftoverFleetRefusalOf(leader, fresh).Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:ik0/ip0/uk1/up0/rx1*1|none*1"));
    }

    [Fact]
    public void A_node_that_tolerates_leftovers_refuses_a_start_whose_leader_tolerates_none()
    {
        var tolerating = new InstanceMoveGateSettings { MaxInPlaceKeys = 1 };
        var fresh = new[] { Node("n1", null), Node("n2", tolerating.AdvertisedLeftoverCaps) };

        InstanceGateInputs.LeftoverFleetRefusalOf(new InstanceMoveGateSettings(), fresh).Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:ik1/ip0/uk0/up0/rx1*1|none*1"));
    }

    [Fact]
    public void A_leader_that_tolerates_leftovers_and_sees_no_other_node_still_lists_its_own_value()
    {
        var leader = new InstanceMoveGateSettings { MaxInPlaceKeys = 1 };

        InstanceGateInputs.LeftoverFleetRefusalOf(leader, [Node("old", null)]).Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:ik1/ip0/uk0/up0/rx1|none*1"));
    }

    private static NodeAdvert Node(string name, string? caps) => new(name, TimeSpan.Zero, caps is null ? ["km"] : ["km", NodeAdvert.LeftoverCapsPrefix + caps]);

    private sealed class Flags(int? value) : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult(value);
    }
}
