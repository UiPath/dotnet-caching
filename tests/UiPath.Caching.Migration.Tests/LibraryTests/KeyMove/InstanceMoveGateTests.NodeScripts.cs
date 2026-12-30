using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A node that runs a side without scripts refuses writes the leader's own capabilities allow, so the start asks every node.
public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(true, "src: node_without_scripts:other")]
    [InlineData(false, "dst: node_without_scripts:other")]
    public async Task A_start_with_a_node_that_runs_a_side_without_scripts_is_refused_and_names_the_node_and_the_side(bool source, string reason)
    {
        var input = WithFleet(Ready(), InstanceMoveRegistrationEvidence.WithoutScripts(source ? RecordSide.Src : RecordSide.Dst));

        (await CheckAsync(input)).Should().Equal(new GateFailure("instance.capabilities", reason));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_that_restarted_without_scripts_after_the_first_look_is_caught_on_the_views_the_start_reads_last(bool onSource)
    {
        var input = WithFleet(Ready());
        var restarted = WithFleet(Ready(), InstanceMoveRegistrationEvidence.WithoutScripts(RecordSide.Src)).Start.Advertised;
        Task<InstanceSideView> Changed(string group, CancellationToken cancellationToken) => Task.FromResult(new InstanceSideView(input.Start.State, restarted, input.Start.ViewStable));
        input = onSource
            ? input with { Source = input.Source with { ReadView = Changed } }
            : input with { Destination = input.Destination with { ReadView = Changed } };

        (await CheckAsync(input)).Should().ContainSingle().Which.Reason.Should().Be("src: node_without_scripts:other");
    }

    [Fact]
    public async Task When_the_leader_has_no_scripts_on_a_side_either_the_gates_decide_as_before()
    {
        var caps = Caps();
        var ready = Ready();
        ready = ready with { Source = ready.Source with { Capabilities = caps with { Masters = [caps.Masters[0] with { Scripts = false }] } } };

        var before = await CheckAsync(WithFleet(ready));
        var after = await CheckAsync(WithFleet(ready, InstanceMoveRegistrationEvidence.WithoutScripts(RecordSide.Src)));

        after.Should().Equal(before);
    }

    [Fact]
    public async Task A_fleet_with_no_such_token_starts_as_before() => (await CheckAsync(WithFleet(Ready()))).Should().BeEmpty();

    // The nodes of a healthy start and one more, which alone carries the tokens.
    private static InstanceMoveGateInput WithFleet(InstanceMoveGateInput input, params string[] tokens)
    {
        var first = input.Start.Advertised[0];
        NodeAdvert[] fleet = [.. input.Start.Advertised, first with { Node = "other", Tokens = [.. first.Tokens, .. tokens] }];
        return input with { Start = input.Start with { Advertised = fleet, Fresh = fleet } };
    }
}
