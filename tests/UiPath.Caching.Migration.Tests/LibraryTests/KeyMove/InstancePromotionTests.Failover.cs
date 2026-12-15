using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    // Calls on one side, by the order the unit sends its scripts or transactions on both paths.
    // Target: 1 CAP, 2 VCHK, 3 PUB, 4 CHK of the publish, 5 WIT of the delete. Source: 1 SNAP, 2 WIT of the publish, 3 CMPDEL, 4 CHK of the delete.
    private const int CaptureCall = 1;
    private const int PublishCall = 3;
    private const int DeleteCall = 3;
    private const int CheckCall = 4;
    private const int SourceWitnessCall = 2;
    private const int TargetWitnessCall = 5;

    // Each case restores one instance to the image it held before the unit, right after the call: the target before the unit, the source before the write.
    public static TheoryData<bool, bool, bool, int, string> FailoverSteps
    {
        get
        {
            var data = new TheoryData<bool, bool, bool, int, string>();
            foreach (var (scripts, reverse) in new[] { (true, false), (false, false), (true, true), (false, true) })
            {
                // The target loses the fence it created at CAP: the publish finds no fence.
                data.Add(scripts, reverse, false, CaptureCall, nameof(InstancePromotionOutcome.FenceMoved));

                // The target loses the publish before its witness: CHK fails and reports the target.
                data.Add(scripts, reverse, false, PublishCall, nameof(InstancePromotionOutcome.Unknown));

                // The target loses the proven publish: EXIST ends the unit and the source copy stays.
                data.Add(scripts, reverse, false, CheckCall, nameof(InstancePromotionOutcome.TargetGone));

                // The source loses the acknowledged write and the delete before its witness: CHK fails and reports the source.
                data.Add(scripts, reverse, true, DeleteCall, nameof(InstancePromotionOutcome.Unknown));

                // The source loses the acknowledged write and the proven delete once the unit has ended.
                data.Add(scripts, reverse, true, CheckCall, nameof(InstancePromotionOutcome.Moved));
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(FailoverSteps))]
    public async Task A_failover_at_any_step_never_serves_an_older_value(bool scripts, bool reverse, bool sourceFails, int call, string outcome)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "failover";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v0");
        var sourceBeforeWrite = await ImageAsync(kit, source, logical);
        var writer = Witness(kit);
        (await writer.EffectAsync(kit.Group, logical, source, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v0", RedisValue.Null), "v1", MoveScripts.NoExpiry, "write", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var targetBeforeUnit = await ImageAsync(kit, target, logical);
        var side = sourceFails ? source : target;
        var expected = Enum.Parse<InstancePromotionOutcome>(outcome);
        var cut = AtCall(Raw(kit, side), call, after: sourceFails ? sourceBeforeWrite : targetBeforeUnit);
        var reported = new List<RecordSide>();
        var promoter = Witness(kit, side == RecordSide.Src ? cut : null, side == RecordSide.Dst ? cut : null, (_, _, rolled) => reported.Add(rolled));

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(expected);

        reported.Should().Equal(expected == InstancePromotionOutcome.Unknown ? [side] : []);
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    public async Task A_failover_that_loses_only_a_witness_never_serves_an_older_value(bool scripts, bool reverse, bool sourceFails)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-witness";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v0");
        var writer = Witness(kit);
        (await writer.EffectAsync(kit.Group, logical, source, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v0", RedisValue.Null), "v1", MoveScripts.NoExpiry, "write", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // The side restores the image it held right before the witness: the source loses the witness of the publish, the target that of the delete.
        var side = sourceFails ? source : target;
        var call = sourceFails ? SourceWitnessCall : TargetWitnessCall;
        Func<Task> restore = () => Task.CompletedTask;
        var cut = AtCall(Raw(kit, side), call, before: async () => restore = await ImageAsync(kit, side, logical), after: () => restore());
        var promoter = side == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await Raw(kit, source).KeyExistsAsync(Records(kit, source, logical).Effect.Data)).Should().BeFalse();
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_target_loss_after_the_source_delete_is_proven_reads_a_miss_and_never_the_older_copy(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-after-delete";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");
        if (reverse)
        {
            await kit.RawSrc.StringSetAsync(L(kit, logical), "older");
        }

        var targetBeforeUnit = await ImageAsync(kit, target, logical);
        var cut = AtCall(Raw(kit, source), CheckCall, after: targetBeforeUnit);
        var promoter = source == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await Raw(kit, source).KeyExistsAsync(Records(kit, source, logical).Effect.Data)).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    public async Task A_change_after_the_check_is_caught_by_the_publish_guard(bool scripts, bool reverse, bool fenceReplaced)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "publish-guard";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var to = Records(kit, target, logical).Effect;
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");
        var record = target == RecordSide.Src ? kit.SrcRecord : kit.DstRecord;

        // At the dispatch of the publish: a writer replaces the fence, or a repair replaces the control identity.
        var cut = AtCall(Raw(kit, target), PublishCall, before: () => fenceReplaced
            ? Raw(kit, target).StringSetAsync(to.Fence, "writer")
            : Raw(kit, target).HashSetAsync(record, StateFields.Id, "after-repair"));
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(fenceReplaced ? InstancePromotionOutcome.FenceMoved : InstancePromotionOutcome.Refused);

        (await Raw(kit, target).KeyExistsAsync(to.Data)).Should().BeFalse();
        (await Raw(kit, target).SetLengthAsync(to.Tokens)).Should().Be(0);
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_target_that_lost_a_proven_effect_is_reported_and_takes_nothing(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "target-rolled";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var from = Records(kit, source, logical);
        await Raw(kit, source).StringSetAsync(from.Effect.Data, "v1");

        // The source witnessed a target effect that the target no longer holds: a failover of the target lost it.
        await Raw(kit, source).SetAddAsync(from.PeerWitnesses, state.Id + "/lost");
        var reported = new List<RecordSide>();

        (await Witness(kit, report: (_, _, side) => reported.Add(side)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(InstancePromotionOutcome.TargetRolled);

        reported.Should().Equal(target);
        (await Raw(kit, target).KeyExistsAsync(Records(kit, target, logical).Effect.Data)).Should().BeFalse();
        (await Raw(kit, source).StringGetAsync(from.Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_capture_under_another_identity_takes_no_fence(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: false, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "capture-guard";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");
        await Raw(kit, target).HashSetAsync(target == RecordSide.Src ? kit.SrcRecord : kit.DstRecord, StateFields.Id, "after-repair");

        (await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Refused);

        (await Raw(kit, target).KeyExistsAsync(Records(kit, target, logical).Effect.Fence)).Should().BeFalse();
    }

    [Fact]
    public async Task A_source_rollback_after_the_snapshot_publishes_the_newest_value_and_keeps_the_restored_copy_unread()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled-after-snapshot";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var beforeWrite = await ImageAsync(kit, RecordSide.Src, logical);
        var writer = Witness(kit);
        (await writer.EffectAsync(kit.Group, logical, RecordSide.Src, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v0", RedisValue.Null), "v1", MoveScripts.NoExpiry, "write", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var promoter = Witness(kit, src: At(kit.RawSrc, SnapshotStep, after: beforeWrite));

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceChanged);

        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v0");
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_healthy_source_effect_between_the_snapshot_and_its_check_ends_the_unit_without_a_rolled_report(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "raced";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var writer = Witness(kit);
        var src = AfterFirstCall(kit.RawSrc, () => writer.EffectAsync(
            kit.Group, logical, RecordSide.Src, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v1", RedisValue.Null), "v2", MoveScripts.NoExpiry, "race", Ct));
        var reported = new List<RecordSide>();

        (await Witness(kit, src: src, report: (_, _, side) => reported.Add(side)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(InstancePromotionOutcome.SourceChanged);

        reported.Should().BeEmpty();
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_repair_identity_refuses_the_publish_of_a_unit_in_flight(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "repaired";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");
        var record = target == RecordSide.Src ? kit.SrcRecord : kit.DstRecord;
        var cut = At(Raw(kit, source), SnapshotStep, after: () => Raw(kit, target).HashSetAsync(record, StateFields.Id, "after-repair"));
        var promoter = reverse ? Witness(kit, dst: cut) : Witness(kit, src: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Refused);

        (await Raw(kit, target).KeyExistsAsync(Records(kit, target, logical).Effect.Data)).Should().BeFalse();
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_connection_change_on_either_instance_abandons_the_unit_before_its_publish(bool source)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reconnected";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var cut = At(kit.RawSrc, SnapshotStep, after: () =>
        {
            kit.Views.Changes.Observe(source ? RecordSide.Src : RecordSide.Dst);
            return Task.CompletedTask;
        });

        (await Witness(kit, src: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_of_the_source_before_the_delete_keeps_both_copies_of_the_same_value(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "changed";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var from = Records(kit, source, logical).Effect;
        await Raw(kit, source).StringSetAsync(from.Data, "v1");
        var cut = At(Raw(kit, target), CheckStep, after: () => Raw(kit, source).StringSetAsync(from.Fence, "bumped"));
        var promoter = reverse ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceChanged);

        (await Raw(kit, target).StringGetAsync(Records(kit, target, logical).Effect.Data)).Should().Be((RedisValue)"v1");
        (await Raw(kit, source).StringGetAsync(from.Data)).Should().Be((RedisValue)"v1");
        (await promoter.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_connection_change_after_the_publish_is_proven_keeps_the_source_copy(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reconnected-before-delete";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");

        // The connection changes with the CHK of the publish on the target: the delete that follows belongs to the old capture.
        var cut = AtCall(Raw(kit, target), CheckCall, after: () =>
        {
            kit.Views.Changes.Observe(source);
            return Task.CompletedTask;
        });
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await Raw(kit, target).StringGetAsync(Records(kit, target, logical).Effect.Data)).Should().Be((RedisValue)"v1");
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Fact]
    public async Task A_connection_change_between_watched_attempts_of_the_source_delete_abandons_it()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "delete-retried";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");

        // Src transactions: 1 SNAP, 2 WIT of the publish, 3 CMPDEL. The first CMPDEL attempt aborts, and the connection changes with it.
        var src = AbortingOnce(kit.RawSrc, DeleteCall, L(kit, logical), () => kit.Views.Changes.Observe(RecordSide.Src));
        var promotion = Witness(kit, src: src).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // The retry waits on the injected clock before its next attempt.
        await kit.Time.WaitForTimerAsync(Ct);
        kit.Time.Advance(TimeSpan.FromMilliseconds(1));

        (await promotion).Should().Be(InstancePromotionOutcome.Abandoned);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_connection_change_while_the_deadline_key_is_set_stops_the_watched_publish(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: false, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reconnected-at-deadline";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var to = Records(kit, target, logical).Effect;
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1", TimeSpan.FromHours(1));
        var cut = InterceptingProxy.Wrap(Raw(kit, target), (method, args) =>
        {
            if (method.Name == nameof(IDatabase.StringSetAsync) && args is [RedisKey key, ..] && key.ToString().Contains("publish-deadline", StringComparison.Ordinal))
            {
                kit.Views.Changes.Observe(target);
            }

            return InterceptingProxy.Proceed;
        });
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await Raw(kit, target).KeyExistsAsync(to.Data)).Should().BeFalse();
        (await Raw(kit, target).SetLengthAsync(to.Tokens)).Should().Be(0);
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"v1");
    }
}
