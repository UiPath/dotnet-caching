using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What a rebuild answers when its write is lost, refused or cut off, read from the state it left in Redis.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StateRebuildAnswerTests(RedisContainerFixture fixture)
{
    private const string Id = "0123456789abcdef0123456789abcdef";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The state is durable on its primary and no replica is known to hold it, so a failover can still lose it. Only a repeated wait tells that it cannot.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_durable_write_whose_wait_was_not_confirmed_is_unknown_until_the_next_call_confirms_it(bool throws)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);
        var unconfirmed = new TransitionResult(TransitionOutcome.CommitUncertain);

        (await RebuildAsync(kit, async run =>
        {
            await run();
            return throws ? throw new TimeoutException("lost") : unconfirmed;
        })).Should().Be((KeyMoveRebuildResult.Unknown, null));

        (await StateAsync(kit)).Should().Match<StateRecord>(state => state.Id == Id && state.Durable);
        (await RebuildAsync(kit, _ => Task.FromResult(unconfirmed), id: "another")).Should().Be((KeyMoveRebuildResult.Unknown, null));
        (await RebuildAsync(kit, _ => throw new TimeoutException("lost"), id: "another")).Should().Be((KeyMoveRebuildResult.Unknown, null));
        (await RebuildAsync(kit, _ => Task.FromResult(new TransitionResult(TransitionOutcome.LeaseLost)), id: "another")).Should().Be((KeyMoveRebuildResult.LeaseBusy, null));
        (await RebuildAsync(kit, run => run(), id: "another")).Should().Be((KeyMoveRebuildResult.NotNeeded, null));
        (await StateAsync(kit)).Id.Should().Be(Id);
    }

    [Fact]
    public async Task A_write_that_applied_and_did_not_commit_is_unknown_and_the_next_call_says_so_too()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);
        var stuck = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));

        (await RebuildAsync(kit, run => run(), stuck)).Should().Be((KeyMoveRebuildResult.Unknown, null));

        (await StateAsync(kit)).Should().Match<StateRecord>(state => state.Id == Id && !state.Durable);
        (await RebuildAsync(kit, run => run(), id: "another")).Should().Be((KeyMoveRebuildResult.Unknown, null));
        (await kit.Sequence.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await RebuildAsync(kit, run => run(), id: "another")).Should().Be((KeyMoveRebuildResult.NotNeeded, null));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_that_may_still_apply_is_never_told_as_refused(bool throws)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);

        (await RebuildAsync(kit, _ => throws
            ? throw new TimeoutException("lost")
            : Task.FromResult(new TransitionResult(TransitionOutcome.BarrierStuck) { TransitUncertain = true }))).Should().Be((KeyMoveRebuildResult.Unknown, null));

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();
    }

    // A failover took the state and the lease after the write. The records it wrote are still there, so neither answer that says nothing was written fits.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_state_lost_again_after_its_write_applied_is_unknown(bool leaseLost)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);
        var failover = new SequenceOptions(BeforeCommit: async _ =>
        {
            await kit.Db.KeyDeleteAsync(kit.StateKey);
            return leaseLost ? new TransitionResult(TransitionOutcome.LeaseLost) : null;
        });

        (await RebuildAsync(kit, run => run(), failover)).Should().Be((KeyMoveRebuildResult.Unknown, null));

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();
        (await kit.ControlAsync(0)).Should().Contain(new HashEntry(StateFields.Id, Id));
    }

    // The first attempt applied and no replica confirmed it. The second one meets a server that lost the write and holds another state.
    [Fact]
    public async Task A_write_that_applied_and_was_refused_when_it_was_repeated_is_unknown()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(100) };
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, options);
        await CommitRecordAsync(kit);
        var applied = false;
        kit.Topology.Wait = (_, _) => 0;
        kit.Topology.BeforeWait = async (_, _) =>
        {
            if (!applied)
            {
                applied = (await StateAsync(kit)).Id == Id;
                await kit.Db.KeyDeleteAsync(kit.StateKey);
                await kit.InitAsync("a");
            }
        };

        (await RebuildAsync(kit, run => run())).Should().Be((KeyMoveRebuildResult.Unknown, null));

        applied.Should().BeTrue();
        (await StateAsync(kit)).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_lease_lost_on_the_way_and_a_state_another_node_wrote_leave_nothing_of_the_rebuild()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);

        (await RebuildAsync(kit, run => run(), new SequenceOptions(HoldsLease: () => false))).Should().Be((KeyMoveRebuildResult.LeaseBusy, null));
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();

        var (result, detail) = await RebuildAsync(kit, async run =>
        {
            await kit.InitAsync("a");
            return await run();
        });

        (result, detail).Should().Be((KeyMoveRebuildResult.Refused, "the stored state is not the one this transition replaces"));
        (await StateAsync(kit)).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_server_that_does_not_answer_before_the_write_leaves_nothing()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await CommitRecordAsync(kit);
        var recovery = new StateRecovery(kit.Store, kit.Store, kit.Records, kit.Sequence, kit.Time) { ReadRouterClaim = (_, _) => throw new RedisException("gone") };

        await FluentActions.Awaiting(() => recovery.RebuildAsync(kit.Group, Request(Id), new SequenceOptions(), Ct)).Should().ThrowAsync<RedisException>();

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();
    }

    private static StateRebuild Request(string id) => new(id, "operator", "lost", 0);

    private static async Task<StateRecord> StateAsync(StateKit kit) => (await kit.Store.ReadAsync(kit.Group, Ct))!;

    private static Task<(KeyMoveRebuildResult Result, string? Detail)> RebuildAsync(
        StateKit kit, Func<Func<Task<TransitionResult>>, Task<TransitionResult>> around, SequenceOptions? options = null, string id = Id) =>
        new StateRecovery(kit.Store, kit.Store, kit.Records, new AroundRun(kit.Sequence, around), kit.Time).RebuildAsync(kit.Group, Request(id), options ?? new SequenceOptions(), Ct);

    private static async Task CommitRecordAsync(StateKit kit)
    {
        var control = kit.Names.Control(kit.Group, 0);
        await kit.Scripts.ControlSyncAsync(control, new ControlRecord(30, "committed", "S3", "fwd", "1", "S2", "fwd", "0", "29", "before", [("a", "n")]) { ForwardGeneration = "run" });
        await kit.Scripts.ControlCommitAsync(control, 30, "committed");
    }

    private sealed class AroundRun(ITransitionSequence inner, Func<Func<Task<TransitionResult>>, Task<TransitionResult>> around) : ITransitionSequence
    {
        public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
            inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

        public Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            around(() => inner.RunAsync(group, expected, target, sequence, cancellationToken));

        public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);

        public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            around(() => inner.ResumeAsync(group, sequence, cancellationToken));
    }
}
