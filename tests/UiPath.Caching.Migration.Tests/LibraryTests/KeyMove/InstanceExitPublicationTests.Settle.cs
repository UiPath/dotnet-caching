using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    private const string BarrierStuckAlert = "barrier_stuck";

    [Fact]
    public async Task A_clean_exit_settles_in_its_publication()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_rolled_key_gets_a_miss_and_the_tokens_its_peer_witnessed(bool keptRolled)
    {
        var rolled = keptRolled ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var logical = kit.LibraryPrefix + "rolled";
        await SeedRolledKeyAsync(kit, logical, rolled, "lost-token");
        var peer = rolled == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var repaired = Records(kit, rolled, logical);
        (await Raw(kit, rolled).KeyExistsAsync(repaired.Effect.Data)).Should().BeFalse();
        (await Raw(kit, rolled).SetMembersAsync(repaired.Effect.Tokens)).Should().Contain((RedisValue)"lost-token");
        (await Raw(kit, peer).StringGetAsync(Records(kit, peer, logical).Effect.Data)).Should().Be((RedisValue)"value");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_rolled_checkpoint_abandons_the_exit_with_an_alert_and_writes_no_data(bool keptRolled)
    {
        var rolled = keptRolled ? RecordSide.Src : RecordSide.Dst;
        var peer = keptRolled ? RecordSide.Dst : RecordSide.Src;
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lacking = witness.ExitCheckpointRecords(kit.Group, rolled)!.Value;
        await Raw(kit, peer).SetAddAsync(witness.ExitCheckpointRecords(kit.Group, peer)!.Value.PeerWitnesses, "checkpoint-token");
        var unwitnessed = Records(kit, rolled, kit.LibraryPrefix + "unwitnessed").Effect.Data;
        await Raw(kit, rolled).StringSetAsync(unwitnessed, "value");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        (await Raw(kit, rolled).SetMembersAsync(lacking.Tokens)).Should().NotContain((RedisValue)"checkpoint-token");
        (await Raw(kit, rolled).StringGetAsync(unwitnessed)).Should().Be((RedisValue)"value");
        await ShouldBeAbandonedAsync(kit, copied);
    }

    [Fact]
    public async Task A_live_generation_that_changes_between_the_fence_reads_leaves_the_settle_open()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;

        var verdict = await kit.Placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, ChangeSourceGeneration, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Open);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleGeneration).Should().Be(settle.KeptGeneration);

        bool ChangeSourceGeneration()
        {
            kit.ChangeServer(RecordSide.Src);
            return true;
        }
    }

    [Fact]
    public async Task A_pass_that_repaired_a_key_is_not_accepted()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var logical = kit.LibraryPrefix + "witnessed";
        await SeedRolledKeyAsync(kit, logical, RecordSide.Src, "first-token");
        var peer = Records(kit, RecordSide.Dst, logical).PeerWitnesses;
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var witnessed = 0;

        var verdict = await kit.Placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, WitnessAnother, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Open);

        bool WitnessAnother()
        {
            kit.RawDst.SetAdd(peer, $"token-{++witnessed}");
            return true;
        }
    }

    [Fact]
    public async Task A_repair_after_the_lease_is_lost_writes_nothing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var logical = kit.LibraryPrefix + "late";
        await SeedRolledKeyAsync(kit, logical, RecordSide.Src, "late-token");
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var checks = 0;

        var verdict = await kit.Placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, () => ++checks == 1, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Open);
        (await kit.RawSrc.StringGetAsync(Records(kit, RecordSide.Src, logical).Effect.Data)).Should().Be((RedisValue)"value");
    }

    [Fact]
    public async Task Resume_puts_back_a_fence_that_was_removed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        await kit.RawDst.HashDeleteAsync(kit.DstRecord, [MoveScripts.ExitFenceEpochField, MoveScripts.ExitFenceGenerationField]);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        (await ControlAsync(kit, RecordSide.Dst))[MoveScripts.ExitFenceEpochField].Should().Be((copied.Ep + 1).ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task Resume_of_an_open_settle_runs_the_pass_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var logical = kit.LibraryPrefix + "late";
        await SeedRolledKeyAsync(kit, logical, RecordSide.Src, "late-token");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Data)).Should().BeFalse();
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeFalse();
        state.Field(StateFields.ExitSettle).Should().Be(state.Id);
    }

    [Fact]
    public async Task A_clean_pass_on_a_new_kept_generation_adopts_it_with_no_data_change()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var kept = (await ControlAsync(kit, RecordSide.Src))[MoveScripts.ExitFenceGenerationField];
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettleGeneration, "lost-run:lost-replication");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleGeneration).Should().Be(kept);
    }

    [Fact]
    public async Task A_settle_whose_two_sides_both_changed_generation_abandons_with_an_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        await kit.RawDst.HashSetAsync(kit.StateKey, [
            new(StateFields.ExitSettleGeneration, "lost-run:lost-replication"),
            new(StateFields.ExitSettleDestination, $"{copied.Ep}|{copied.Id}|other-run:other-replication"),
        ]);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        await ShouldBeAbandonedAsync(kit, copied);
    }

    [Fact]
    public async Task A_settle_whose_control_lost_the_copied_identity_abandons_with_an_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        await kit.RawDst.HashSetAsync(kit.Placement.Control(RecordSide.Dst, kit.Group).Single().Key, StateFields.Id, "rolled-back");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        await ShouldBeAbandonedAsync(kit, copied);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_prefence_pair_that_both_fences_carry_settles_on_the_bracket_alone(string? changed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var logical = kit.LibraryPrefix + "bracketed";
        await SeedRolledKeyAsync(kit, logical, RecordSide.Src, "bracketed-token");
        var pair = (await ((IGenerationSource)kit.Generations).ReadPairAsync(Ct))!.Value;
        var other = new ServerGeneration("other-run", "other-replication");
        var prefence = changed switch { "src" => pair with { Src = other }, "dst" => pair with { Dst = other }, _ => pair };
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);

        var verdict = await witness.SettleExitAsync(kit.Group, settle, prefence, () => true, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Settled);
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Data)).Should().Be(changed is null);
    }

    [Fact]
    public async Task A_settle_pass_that_can_repair_works_on_few_keys_at_once()
    {
        const int atOnce = 32;
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var logical = Enumerable.Range(0, 200).Select(i => (RedisValue)$"{kit.LibraryPrefix}key{i}").ToArray();
        await kit.RawSrc.SetAddAsync(kit.Placement.Names(RecordSide.Src).WitnessIndex(kit.Group, 0), logical);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var (asked, running, most) = (0, 0, 0);
        var batch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var views = MoveViews.Create(Counting(kit.RawSrc), Counting(kit.RawDst), kit.SrcPrefix);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: false);

        var verdict = await placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, () => true, lease.Fence, Ct);

        verdict.Should().Be(ExitSettleVerdict.Settled);
        most.Should().Be(2 * atOnce, "each key is read on both sides");

        IDatabase Counting(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] names, RedisValue[] values, ..] && script == MoveScripts.SampleWitnessScript
                ? SampleAsync(database, script, names, values)
                : InterceptingProxy.Proceed);

        async Task<RedisResult> SampleAsync(IDatabase database, string script, RedisKey[] names, RedisValue[] values)
        {
            var now = Interlocked.Increment(ref running);
            for (var seen = Volatile.Read(ref most); now > seen; seen = Volatile.Read(ref most))
            {
                Interlocked.CompareExchange(ref most, now, seen);
            }

            if (Interlocked.Increment(ref asked) == 2 * atOnce)
            {
                batch.SetResult();
            }

            try
            {
                await batch.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
                return await database.ScriptEvaluateAsync(script, names, values, CommandFlags.DemandMaster);
            }
            finally
            {
                Interlocked.Decrement(ref running);
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_settle_pass_without_the_lease_stays_open_and_a_refused_fence_is_final(bool leased)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        if (leased)
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, "other");
        }

        var verdict = await kit.Placement.Witnesses(kit.Generations, kit.Time).SettleExitAsync(kit.Group, settle, null, () => leased, lease.Fence, Ct);

        verdict.Should().Be(leased ? ExitSettleVerdict.FenceRefused : ExitSettleVerdict.Open);
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData(StateFields.ExitSettleKept, "other")]
    [InlineData(StateFields.ExitSettleSource, "malformed")]
    [InlineData(StateFields.ExitSettleDestination, "0|other|run:replication")]
    [InlineData(StateFields.ExitSettleGeneration, "")]
    public async Task A_settle_record_is_read_only_when_it_is_whole(string? field, string? value)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        if (field is not null)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, field, value);
        }

        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!);

        (settle is not null).Should().Be(field is null);
    }

    [Theory]
    [InlineData("unfenced")]
    [InlineData("id")]
    [InlineData("epoch")]
    [InlineData("pending")]
    [InlineData("scripts off")]
    public async Task The_exit_repair_requires_the_fenced_durable_identity(string refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var records = Records(kit, RecordSide.Src, kit.LibraryPrefix + "unfenced");
        await kit.RawSrc.StringSetAsync(records.Effect.Data, "value");
        if (refusal != "unfenced")
        {
            await FenceBothAsync(kit, copied);
        }

        if (refusal == "pending")
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Durable, "0");
        }

        var scripts = new MoveScripts(kit.RawSrc, refusal != "scripts off", kit.SrcCapabilities.Version);
        var (id, ep) = refusal switch { "id" => ("other", copied.Ep), "epoch" => (copied.Id, copied.Ep - 1), _ => (copied.Id, copied.Ep) };

        var repaired = await scripts.ExitRepairAsync(kit.SrcRecord, records.Effect.Tokens, records.TokenDigest, [records.Effect.Data], id, ep, copied.Ep + 1, ["token"]);

        repaired.Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(records.Effect.Data)).Should().Be((RedisValue)"value");
    }

    // A side whose data stayed but whose tokens lost one its peer witnessed, as a failover that lost the effect leaves it.
    private static async Task SeedRolledKeyAsync(TwoServerKit kit, string logical, RecordSide rolled, string token)
    {
        var peer = rolled == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var names = kit.Placement.Names(side);
            await Raw(kit, side).SetAddAsync(names.WitnessIndex(kit.Group, names.SlotOfContractKey(logical)), logical);
            await Raw(kit, side).StringSetAsync(Records(kit, side, logical).Effect.Data, "value");
        }

        await Raw(kit, peer).SetAddAsync(Records(kit, peer, logical).PeerWitnesses, token);
    }

    private static InstanceKeyRecords Records(TwoServerKit kit, RecordSide side, string logical) =>
        kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical);

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
}
