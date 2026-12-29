using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A recovered state names the failover evidence that the recovering node proves it with, and a node of another mode leaves a stored move alone.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StateRecoveryEvidenceTests(RedisContainerFixture fixture)
{
    private const string Field = "fe";
    private static readonly EvidenceAnswer Lacks = new(true, "INFO has no master_replid");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_recreated_state_names_the_mode_of_the_node_that_recovers_it(bool simple)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var init = await kit.InitAsync("a");
        var target = StateKit.TargetFrom(init, "S3", "fwd", 1);
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), target, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.Db.KeyDeleteAsync(kit.StateKey);

        var result = await Recovery(kit, Mode(kit, null, simple)).RecreateAsync(kit.Group, [new PeerIdentity("S3", "fwd", target.Ep, target.Id)], ["a"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        await ExpectAsync(kit, "S3", simple);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reasserted_state_keeps_the_mode_of_the_move(bool simple)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var stored = await StoredAsync(kit, simple);

        var result = await Recovery(kit, Mode(kit, stored, simple)).ReassertAsync(kit.Group, "operator confirmed", null, null, null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        await ExpectAsync(kit, "S3", simple);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_of_the_other_mode_recovers_no_stored_move(bool simple)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var stored = await StoredAsync(kit, simple: !simple);
        var before = await kit.Db.HashGetAllAsync(kit.StateKey);
        var mode = Mode(kit, stored, simple);
        await mode.AskAsync([("server", _ => Task.FromResult(simple ? Lacks : EvidenceAnswer.Given))], Ct);

        var result = await Recovery(kit, mode).ReassertAsync(kit.Group, "operator confirmed", null, null, null, Ct);

        result.Should().Match<RecoveryResult>(r => r.Outcome == RecoveryOutcome.StateChanged && r.Detail == "instance_evidence_lost");
        (await kit.Db.HashGetAllAsync(kit.StateKey)).Should().BeEquivalentTo(before);
    }

    [Theory]
    [InlineData(true, "a", false)]
    [InlineData(true, "", true)]
    [InlineData(false, "a", true)]
    public async Task A_simple_node_recreates_no_state_that_holds_a_cache_without_a_refill(bool simple, string kept, bool recreated)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var init = await kit.InitAsync("a", "b");
        var target = StateKit.TargetFrom(init, "S3", "fwd", 1);
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), target, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.Db.KeyDeleteAsync(kit.StateKey);

        var result = await Recovery(kit, Mode(kit, null, simple), kept).RecreateAsync(kit.Group, [new PeerIdentity("S3", "fwd", target.Ep, target.Id)], ["a", "b"], null, Ct);

        (await kit.Db.KeyExistsAsync(kit.StateKey)).Should().Be(recreated);
        ExpectRefusal(result, !recreated);
    }

    [Fact]
    public void A_cache_that_is_not_registered_here_counts_as_one_without_a_refill()
    {
        KeyMoveCache Cache(string id, bool noOrigin, bool atMostOnce, bool acceptRefill) => new(id, "g1", noOrigin, atMostOnce, acceptRefill, null, $"l:{id}:*", k => $"l:{id}:{k}", k => k, $"n:{id}:*", k => $"n:{id}:{k}", k => k);
        var facts = new RegisteredGroupFacts([Cache("a", false, false, false), Cache("b", true, false, true), Cache("c", true, false, false), Cache("d", false, true, false)]);

        facts.CachesWithoutRefill("g1", ["gone", "a", "b", "c", "d"]).Should().Equal("c", "d", "gone");
        facts.CachesWithoutRefill("g2", ["a"]).Should().Equal("a");
    }

    [Theory]
    [InlineData("a", false)]
    [InlineData("", true)]
    public async Task A_simple_node_reasserts_no_state_that_holds_a_cache_without_a_refill(string kept, bool reasserted)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var stored = await StoredAsync(kit, simple: true);

        var result = await Recovery(kit, Mode(kit, stored, true), kept).ReassertAsync(kit.Group, "operator confirmed", null, null, null, Ct);

        ((await kit.Store.ReadAsync(kit.Group, Ct))!.Id != stored.Id).Should().Be(reasserted);
        ExpectRefusal(result, !reasserted);
    }

    private static void ExpectRefusal(RecoveryResult result, bool refused)
    {
        if (refused)
        {
            result.Should().Match<RecoveryResult>(r => r.Outcome == RecoveryOutcome.StateChanged && r.Detail == "start.simple_needs_origin:a");
        }
        else
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        }
    }

    private static StateRecovery Recovery(StateKit kit, EvidenceMode mode, string kept = "") =>
        new(kit.Store, kit.Store, kit.Records, kit.Sequence, kit.Time)
        {
            Evidence = new WiredEvidence(mode, mode.Simple, true),
            WithoutRefill = (_, caches) => [.. caches.Where(cache => cache == kept)],
        };

    private static EvidenceMode Mode(StateKit kit, StateRecord? stored, bool simple) =>
        new(simple ? FailoverEvidence.Simple : FailoverEvidence.Strong, [kit.Group], _ => stored, null, kit.Time);

    // A move whose record is ahead of its state, as a failover to a replica that lagged leaves it.
    private static async Task<StateRecord> StoredAsync(StateKit kit, bool simple)
    {
        var init = await kit.InitAsync("a");
        var target = WiredEvidence.Bind(StateKit.TargetFrom(init, "S3", "fwd", 1), simple, init);
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), target, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var control = kit.Names.Control(kit.Group, 0);
        await kit.Scripts.ControlSyncAsync(control, new ControlRecord(target.Ep + 100, "newer", "S3", "fwd", "1", "S3", "fwd", "1", target.Ep.ToString(System.Globalization.CultureInfo.InvariantCulture), target.Id, [("a", "n")]));
        await kit.Scripts.ControlCommitAsync(control, target.Ep + 100, "newer");
        var stored = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        stored.Field(Field).Should().Be(simple ? "s" : string.Empty);
        return stored;
    }

    private static async Task ExpectAsync(StateKit kit, string state, bool simple)
    {
        var recovered = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        recovered.State.Should().Be(state);
        recovered.Durable.Should().BeTrue();
        recovered.Field(Field).Should().Be(simple ? "s" : string.Empty);
    }
}
