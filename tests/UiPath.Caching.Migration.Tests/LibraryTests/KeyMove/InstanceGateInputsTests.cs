using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// No plain write of the start state is in flight only when every node is fresh and acknowledges that state.
public sealed class InstanceGateInputsTests
{
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData("acked", true)]
    [InlineData("one_not_acked", false)]
    [InlineData("one_stale", false)]
    [InlineData("one_from_the_future", false)]
    [InlineData("no_nodes", false)]
    [InlineData("no_state", false)]
    public void Plain_writes_are_drained_only_when_every_node_is_fresh_and_acknowledges_the_state(string fleet, bool drained)
    {
        var state = PlannerKit.State("S0", ep: 7);
        IReadOnlyList<NodeAdvert> adverts = fleet switch
        {
            "one_not_acked" => [PlannerKit.Advert("n1", acks: state), PlannerKit.Advert("n2", acks: state with { Id = "other" })],
            "one_stale" => [PlannerKit.Advert("n1", acks: state), PlannerKit.Advert("n2", acks: state) with { Age = Fresh + TimeSpan.FromTicks(1) }],
            "one_from_the_future" => [PlannerKit.Advert("n1", acks: state), PlannerKit.Advert("n2", acks: state) with { Age = TimeSpan.FromTicks(-1) }],
            "no_nodes" => [],
            _ => [PlannerKit.Advert("n1", acks: state), PlannerKit.Advert("n2", acks: state) with { Age = Fresh }],
        };

        InstanceGateInputs.Acknowledged(adverts, PlannerKit.Group, fleet == "no_state" ? null : state, Fresh).Should().Be(drained);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void A_pending_state_is_drained_when_every_node_acknowledges_its_committed_predecessor(bool durable, bool drained)
    {
        var stored = PlannerKit.State("S1", ep: 10, durable: durable, prev: "S0:none:0:9:id9");
        var prior = InstanceGateApproval.PreviousState(stored with { Durable = false })!;

        InstanceGateInputs.Acknowledged([PlannerKit.Advert("n1", acks: prior), PlannerKit.Advert("n2", acks: stored)], PlannerKit.Group, stored, Fresh).Should().Be(drained);
    }

    [Fact]
    public void A_pending_state_is_not_drained_while_a_node_acknowledges_an_older_identity()
    {
        var stored = PlannerKit.State("S1", ep: 10, durable: false, prev: "S0:none:0:9:id9");

        InstanceGateInputs.Acknowledged([PlannerKit.Advert("n1", acks: PlannerKit.State("S0", ep: 8)), PlannerKit.Advert("n2", acks: stored)], PlannerKit.Group, stored, Fresh)
            .Should().BeFalse("an older identity is neither the stored state nor its committed predecessor");
    }

    [Theory]
    [InlineData("127.0.0.1:1,allowAdmin=true", true)]
    [InlineData("127.0.0.1:1", false)]
    public void The_destination_barrier_allows_admin_only_when_its_configuration_does(string configuration, bool allows)
    {
        var connection = Substitute.For<IConnectionMultiplexer>();
        connection.Configuration.Returns(configuration);

        InstanceGateInputs.AllowsAdmin(connection).Should().Be(allows);
    }

    [Theory]
    [InlineData(false, false, false, false)]
    [InlineData(true, false, false, true)]
    [InlineData(true, false, true, false)]
    [InlineData(true, true, true, true)]
    public void The_requirements_of_a_registered_cache_keep_its_refill_and_claim_declarations(bool noOrigin, bool atMostOnce, bool acceptRefill, bool mustKeep)
    {
        var cache = new KeyMoveCache("a", PlannerKit.Group, noOrigin, atMostOnce, acceptRefill, null, "*", key => key, key => key, "*", key => key, key => key);

        var requirements = InstanceGateInputs.Requirements(cache, streams: false);

        (requirements.NoOrigin, requirements.AtMostOnce, requirements.AcceptRefill, requirements.MustKeep).Should().Be((noOrigin, atMostOnce, acceptRefill, mustKeep));
    }

    [Fact]
    public async Task The_capability_snapshot_reads_the_generations_before_it_probes()
    {
        var ct = TestContext.Current.CancellationToken;
        var order = new List<string>();
        var generations = new OrderedGenerations(order);

        Task<SideCapabilities> ProbeAsync(RecordSide side, CancellationToken cancellationToken)
        {
            order.Add("probe:" + side);
            return Task.FromResult(new SideCapabilities([], ScanMode.PerShard, false, [], []));
        }

        var snapshot = await CapabilitySnapshot.ReadAsync(generations, ProbeAsync, ct);

        order.Should().Equal("generation:Src", "generation:Dst", "probe:Src", "probe:Dst");
        snapshot.Generations.Should().Be(new GenerationPair(new ServerGeneration("run", "repl"), new ServerGeneration("run", "repl")));
    }

    private sealed class OrderedGenerations(List<string> order) : IGenerationSource
    {
        public Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
        {
            order.Add("generation:" + side);
            return Task.FromResult<ServerGeneration?>(new ServerGeneration("run", "repl"));
        }
    }
}
