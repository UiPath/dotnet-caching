using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Fact]
    public async Task A_second_repair_cannot_overwrite_one_that_is_still_unfinished()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var first = kit.LibraryPrefix + "first";
        var second = kit.LibraryPrefix + "second";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        StateRecord? pending = null;
        var target = witness.CreateRepairTarget(state, first, RecordSide.Dst);

        (await kit.RunAsync(state, target, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: HoldAsync)))
            .Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        ((Action)(() => witness.CreateRepairTarget(pending!, second, RecordSide.Src))).Should().Throw<InvalidOperationException>();
        (await kit.ReadStateAsync())!.Field(InstanceWitness.RepairIdentity).Should().Be(target.Id);

        var resumed = (await kit.RunAsync(state, target, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync)));
        resumed.Outcome.Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        var next = witness.CreateRepairTarget(repaired, second, RecordSide.Src);
        next.Set.Should().Contain((InstanceWitness.RepairIdentity, next.Id));

        async Task<TransitionResult?> HoldAsync(CancellationToken ct)
        {
            pending = (await kit.ReadStateAsync())!;
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        async Task<TransitionResult?> FinishAsync(CancellationToken ct) =>
            await witness.FinishKeyRepairAsync(kit.Group, (await kit.ReadStateAsync())!, () => Task.FromResult(lease.HoldsLease), ct) ? null : new TransitionResult(TransitionOutcome.CommitIncomplete);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_repair_finishes_when_an_effect_under_its_identity_landed_first(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "written-during-repair";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var local = source ? kit.RawSrc : kit.RawDst;
        var peer = source ? kit.RawDst : kit.RawSrc;
        var records = Records(kit, side, logical);
        var witnesses = Records(kit, source ? RecordSide.Dst : RecordSide.Src, logical).PeerWitnesses;
        await peer.SetAddAsync(witnesses, "lost-token");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var target = witness.CreateRepairTarget(state, logical, side);
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync);

        (await kit.RunAsync(state, target, options)).Outcome.Should().Be(TransitionOutcome.Completed);

        (await local.StringGetAsync(records.Effect.Data)).Should().Be((RedisValue)"app-value");
        var tokens = await local.SetMembersAsync(records.Effect.Tokens);
        tokens.Select(token => token.ToString()).Should().BeEquivalentTo([target.Id + "/app", target.Id + "/repair-" + (source ? "src" : "dst")]);
        (await peer.SetMembersAsync(witnesses)).Should().BeEquivalentTo(tokens);
        (await witness.SettleAsync(kit.Group, target.Id, () => true, Ct)).Should().BeTrue();

        async Task<TransitionResult?> FinishAsync(CancellationToken ct)
        {
            var pending = (await kit.ReadStateAsync())!;
            (await EffectAsync(witness, kit, pending.Id, logical, side, RedisValue.Null, "app-value", "app")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
            return await witness.FinishKeyRepairAsync(kit.Group, pending, () => Task.FromResult(lease.HoldsLease), ct) ? null : new TransitionResult(TransitionOutcome.CommitIncomplete);
        }
    }
}