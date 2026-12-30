using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The lease of a leader says nothing of its entry in the node list, and a process that picks its move reads that list to find a leader.
public sealed partial class InstanceMoveGateTests
{
    [Fact]
    public async Task A_leader_with_no_entry_of_its_own_starts_no_move()
    {
        var input = Ready();

        (await CheckAsync(input with { OwnNode = "leader#router" })).Should().Equal(
            new GateFailure("start.node_list", "src:own_entry_missing"), new GateFailure("start.node_list", "dst:own_entry_missing"));
        (await CheckAsync(input with { OwnNode = input.Start.Advertised[0].Node })).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, "src:own_entry_missing")]
    [InlineData(false, "dst:own_entry_missing")]
    public async Task An_own_entry_that_is_missing_on_one_side_is_named_by_side(bool onSource, string reason)
    {
        var input = WithFleet(Ready());
        var others = input.Start.Advertised.Where(node => node.Node != "other").ToArray();
        Task<InstanceSideView> Lost(string group, CancellationToken cancellationToken) => Task.FromResult(new InstanceSideView(input.Start.State, others, input.Start.ViewStable));
        input = onSource
            ? input with { OwnNode = "other", Source = input.Source with { ReadView = Lost } }
            : input with { OwnNode = "other", Destination = input.Destination with { ReadView = Lost } };

        (await CheckAsync(input)).Where(failure => failure.Reason.EndsWith("own_entry_missing", StringComparison.Ordinal)).Should().Equal(new GateFailure("start.node_list", reason));
    }

    /// <summary>The group refuses writes until a pending start completes, and every process can read that state, so its recovery does not wait for an entry.</summary>
    [Fact]
    public async Task A_leader_with_no_entry_of_its_own_still_completes_a_pending_start()
    {
        var (input, pending) = PendingStart(durable: false, recorded: null, marker: false);

        var decision = await RecoverAsync(input with { OwnNode = "leader#router" }, pending);

        decision.Failures.Should().NotContain(failure => failure.Reason.EndsWith("own_entry_missing", StringComparison.Ordinal));
    }
}
