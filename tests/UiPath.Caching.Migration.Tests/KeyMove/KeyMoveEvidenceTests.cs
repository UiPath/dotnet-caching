using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A node chooses the failover evidence by what its server gives, follows the one a running move was started in, and never mixes the two.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveEvidenceTests(RedisFixture fixture)
{
    private const string Lost = "instance_evidence_lost";
    private const string Fallback = "instance_evidence_fallback";
    private const string OneSlot = "start.simple_needs_one_slot:no_hash_tag";
    private static readonly string[] Stages = ["S1", "S2", "S3", "S4", "S5"];
    private static readonly EvidenceAnswer Lacks = new(true, "INFO has no master_replid");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_server_that_gives_the_strong_evidence_moves_with_it_and_holds_no_mark()
    {
        await using var host = await HostAsync(FailoverEvidence.Strong);

        host.Node.Evidence.StrongGiven.Should().BeTrue("the node asked its server at the start");
        await ToAsync(host, "S5");

        (await host.StateAsync()).FieldNames.Should().NotContain(StateFields.FailoverEvidence);
        (await host.Db.KeyExistsAsync(host.Names.Mark)).Should().BeFalse();
        host.Alerts.Should().NotContain(alert => alert.Code == Fallback);
    }

    [Fact]
    public async Task A_simple_move_names_its_mode_and_keeps_one_mark_and_its_end_takes_the_mode_away_and_lets_the_mark_expire()
    {
        await using var host = await HostAsync(FailoverEvidence.Simple);
        await host.SeedAsync("a", [1]);
        await ToAsync(host, "S1");
        var mark = await MarkAsync(host);
        mark.Should().StartWith("m");
        (await host.StateAsync()).Field(StateFields.FailoverEvidence).Should().Be("s");
        (await host.Db.KeyTimeToLiveAsync(host.Names.Mark)).Should().BeNull("the mark of a running move does not expire");

        await ToAsync(host, "S5", from: "S1");
        await FinishAsync(host);

        (await host.StateAsync()).FieldNames.Should().NotContain(StateFields.FailoverEvidence);
        await host.StepAsync();
        (await MarkAsync(host)).Should().Be(mark, "one mark holds from the start to the end");
        (await host.Db.KeyTimeToLiveAsync(host.Names.Mark)).Should().NotBeNull().And.BeLessThanOrEqualTo(TimeSpan.FromHours(1));
        await host.AssertValueAsync("a", [1]);
        host.Alerts.Should().NotContain(alert => alert.Code == Fallback, "the setting asked for the mode");
    }

    [Fact]
    public async Task A_server_that_lacks_the_strong_evidence_gives_the_simple_mode_and_one_alert()
    {
        await using var host = await HostAsync(FailoverEvidence.Strong);

        await AnswerAsync(host, Lacks);
        await host.FollowEvidenceAsync();
        await AnswerAsync(host, Lacks);
        await host.FollowEvidenceAsync();

        host.Alerts.Where(alert => alert.Code == Fallback).Select(alert => alert.Detail).Should().Equal("server: INFO has no master_replid");
        await ToAsync(host, "S1");
        (await host.StateAsync()).Field(StateFields.FailoverEvidence).Should().Be("s");
    }

    [Fact]
    public async Task A_node_in_the_strong_mode_follows_a_simple_move_through_new_services_and_goes_back_when_the_move_is_over()
    {
        await using var host = await HostAsync(FailoverEvidence.Strong);
        await host.SeedAsync("a", [1]);
        await ToAsync(host, "S1");
        await host.Db.HashSetAsync(host.Names.State(MovingCacheHost.Group), StateFields.FailoverEvidence, "s");
        await host.ReadStateAsync();
        var before = host.Runtime;

        (await host.StepAsync())!.Should().BeNull("the leader takes no step of a move in the other mode");
        await host.FollowEvidenceAsync();

        host.Node.Evidence.Simple.Should().BeTrue();
        host.Runtime.Should().NotBeSameAs(before);
        await ToAsync(host, "S5", from: "S1");
        await FinishAsync(host);
        await host.ReadStateAsync();
        await host.FollowEvidenceAsync();
        host.Node.Evidence.Simple.Should().BeFalse("no group moves in the simple mode any more, and the server gives the strong evidence");
        await host.AssertValueAsync("a", [1]);
    }

    [Fact]
    public async Task A_running_strong_move_is_held_while_the_server_lacks_the_evidence_and_goes_on_when_it_gives_it_again()
    {
        await using var host = await HostAsync(FailoverEvidence.Strong);
        await ToAsync(host, "S1");

        await AnswerAsync(host, Lacks);
        await host.FollowEvidenceAsync();
        await host.StepAsync();

        host.Node.Evidence.Simple.Should().BeFalse("the two forms are never mixed in one move");
        (await host.StateAsync()).Should().Match<StateRecord>(state => state.HoldAuto == Lost && state.State == "S1");
        host.Alerts.Should().Contain(alert => alert.Code == "held" && alert.Detail == "auto:" + Lost);

        host.Clock.Advance(EvidenceMode.AskAgainAfter);
        await host.FollowEvidenceAsync();
        await host.AdvanceAsync("S2");
        (await host.StateAsync()).HoldAuto.Should().BeEmpty();
    }

    [Fact]
    public async Task The_node_keeps_the_mark_fresh_while_a_simple_move_runs_and_stops_with_the_node()
    {
        await using var host = await HostAsync(FailoverEvidence.Simple);
        await ToAsync(host, "S1");
        var raised = await RaisedAtAsync(host);

        for (var tick = 0; tick < 200 && await RaisedAtAsync(host) == raised; tick++)
        {
            host.Clock.Advance(MarkTicker.Interval);
        }

        raised = await RaisedAtAsync(host);
        raised.Should().NotBe(RedisValue.Null);
        await host.StopNodeAsync();
        var last = await RaisedAtAsync(host);
        for (var tick = 0; tick < 20; tick++)
        {
            host.Clock.Advance(MarkTicker.Interval);
            (await RaisedAtAsync(host)).Should().Be(last);
        }
    }

    [Fact]
    public async Task A_cluster_whose_records_have_no_common_slot_serves_its_caches_and_refuses_only_the_start_of_a_simple_move()
    {
        await using var host = await HostAsync(FailoverEvidence.Simple, cluster: true);
        host.Names.NeedsContractSlotIndex.Should().BeTrue("the names of this group have no hash tag");
        await host.SeedAsync("a", [1]);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);

        for (var step = 0; step < 60 && !(await host.StateAsync()).Field(StateFields.Blocked).Contains(OneSlot, StringComparison.Ordinal); step++)
        {
            await host.StepAsync();
        }

        var state = await host.StateAsync();
        state.Field(StateFields.Blocked).Should().Contain(OneSlot);
        state.State.Should().Be("S0");
        await host.AssertValueAsync("a", [1]);
    }

    private static async Task ToAsync(MovingCacheHost host, string target, string from = "S0")
    {
        if (from == "S0")
        {
            await host.PrepareMoveAsync();
            await host.SetStageAsync(3);
        }

        foreach (var state in Stages.Where(state => string.CompareOrdinal(state, from) > 0 && string.CompareOrdinal(state, target) <= 0))
        {
            if (state == "S4")
            {
                await host.StartMoverAsync();
                await host.WaitForMoverPassAsync();
                await host.StopMoverAsync();
                await host.SetStageAsync(4);
            }
            else if (state == "S5")
            {
                await host.SetStageAsync(5);
            }

            await host.AdvanceAsync(state);
        }
    }

    // The leader ends the move once its sweep is confirmed, and takes the mode away with it.
    private static async Task FinishAsync(MovingCacheHost host)
    {
        // The mover of the host is stopped, so the mark of the finished sweep is set by hand.
        await host.Db.HashSetAsync(host.Names.State(MovingCacheHost.Group), StateFields.Swept, (await host.StateAsync()).Id).WaitAsync(Ct);
        for (var step = 0; step < 10; step++)
        {
            var state = await host.StateAsync();
            if (state.MoveFinished && state.Field(StateFields.FailoverEvidence).Length == 0)
            {
                return;
            }

            await host.StepAsync();
        }

        Assert.Fail($"The move did not end: {await host.StateAsync()}");
    }

    private static async Task<string?> MarkAsync(MovingCacheHost host) => await host.Db.HashGetAsync(host.Names.Mark, "g");

    private static async Task<RedisValue> RaisedAtAsync(MovingCacheHost host) => await host.Db.HashGetAsync(host.Names.Mark, "t").WaitAsync(Ct);

    // Stands for the answer of a server that no test server gives.
    private static Task AnswerAsync(MovingCacheHost host, EvidenceAnswer answer) => host.Node.Evidence.AskAsync([("server", _ => Task.FromResult(answer))], Ct);

    private Task<MovingCacheHost> HostAsync(FailoverEvidence evidence, bool cluster = false) => MovingCacheHost.CreateAsync(fixture, cluster, acceptRefill: true, nodeClaim: true, evidence: evidence);
}
