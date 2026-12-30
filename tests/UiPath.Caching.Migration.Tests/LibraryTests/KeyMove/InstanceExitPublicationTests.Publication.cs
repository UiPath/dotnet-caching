using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task A_lease_lost_at_the_transit_is_reported_as_lost_and_publishes_nothing_more()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Trace.Clear();
        var lease = await LeaseAsync(kit);
        var lost = false;
        kit.OnExec = step =>
        {
            if (step == DstTransitStep && !lost)
            {
                lost = true;
                kit.RawDst.KeyDelete(lease.Fence!.Key);
            }
        };

        // The lease comes back at once, so only a leader that stops at the lost TRANSIT reports it.
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            if (lost && side == RecordSide.Dst && key == kit.StateKey)
            {
                kit.RawDst.StringSet(lease.Fence!.Key, lease.Fence.Token);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        kit.Trace.Count(step => step == DstTransitStep).Should().Be(1);
        (await kit.ReadStateAsync())!.Id.Should().Be(copied.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fence_that_throws_is_not_published_and_lifts_the_fences(bool onSource)
    {
        var failing = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var tokens = kit.Placement.Witnesses(kit.Generations, kit.Time).ExitCheckpointRecords(kit.Group, failing)!.Value.Tokens;
        var db = failing == RecordSide.Src ? kit.RawSrc : kit.RawDst;
        await db.KeyDeleteAsync(tokens);
        await db.StringSetAsync(tokens, "unreadable");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_replica_answer_to_a_settle_fence_leaves_the_settle_open()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var replica = InterceptingProxy.Wrap(kit.RawSrc, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script && script == MoveScripts.FenceExitScript
                ? Task.FromResult(RedisResult.Create([RedisResult.Create((RedisValue)MoveScripts.ControlGenerationChanged, ResultType.Integer)]))
                : InterceptingProxy.Proceed);
        var views = MoveViews.Create(replica, kit.RawDst, kit.SrcPrefix);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: false);

        var verdict = await placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, () => true, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Open);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().Be(settle.Id);
    }

    [Fact]
    public async Task A_transit_that_landed_unconfirmed_settles_with_a_pass_of_its_own_not_the_prefence_bracket()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var logical = kit.LibraryPrefix + "rolled";
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Lost, times: TransitSendsPerAttempt));
        var seeded = false;
        kit.OnExec = step =>
        {
            if (step == DstTransitStep && !seeded)
            {
                seeded = true;
                SeedRolledKey(kit, logical, RecordSide.Src, "lost-token");
            }
        };

        var pair = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        pair.Should().NotBeNull("the scan before the fences is clean");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), pair, Ct);

        result.Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var repaired = Records(kit, RecordSide.Src, logical);
        (await kit.RawSrc.KeyExistsAsync(repaired.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.SetMembersAsync(repaired.Effect.Tokens)).Should().Contain((RedisValue)"lost-token");
    }

    [Fact]
    public async Task A_retry_that_finds_the_transit_landed_settles_without_fencing_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Trace.Clear();
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Lost, times: 1));
        var landed = false;
        var reads = 0;
        kit.OnExec = step => landed |= step == DstTransitStep;

        // The settle record reads as malformed until the retry reads the state.
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            if (!landed || side != RecordSide.Dst || key != kit.StateKey)
            {
                return;
            }

            reads++;
            kit.RawDst.HashSet(kit.StateKey, StateFields.ExitSettleKept, reads < RetryStateRead ? "other" : "src");
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        kit.Trace.Count(step => step == DstTransitStep).Should().Be(1);
    }

    [Fact]
    public async Task A_publication_refused_for_its_fences_on_both_attempts_reports_that_refusal()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.OnExec = step =>
        {
            if (step == DstTransitStep)
            {
                kit.RawDst.HashDelete(kit.DstRecord, MoveScripts.ExitFenceEpochField);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: InstanceTransitionSequence.ExitPublicationMismatch));
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    private static void SeedRolledKey(TwoServerKit kit, string logical, RecordSide rolled, string token)
    {
        var peer = rolled == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var names = kit.Placement.Names(side);
            Raw(kit, side).SetAdd(names.WitnessIndex(kit.Group, names.SlotOfContractKey(logical)), logical);
            Raw(kit, side).StringSet(Records(kit, side, logical).Effect.Data, "value");
        }

        Raw(kit, peer).SetAdd(Records(kit, peer, logical).PeerWitnesses, token);
    }
}
