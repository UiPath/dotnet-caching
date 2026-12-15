using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_promotion_after_flushing_a_repair_batch_preserves_the_old_peer_witnesses(bool scripts, bool checkpoint)
    {
        await using var kit = await OpenCheckpointedAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "cut-before-peer";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, logical, RecordSide.Src);
        var peer = witness.Keys(kit.Group, logical, RecordSide.Dst);
        if (!checkpoint)
        {
            (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "stale")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
            await kit.RawSrc.KeyDeleteAsync(local.Key.Effect.Tokens);
        }

        await kit.RawSrc.KeyDeleteAsync(local.Checkpoints.Tokens);
        var target = TwoServerKit.Target(state, state.State, state.Direction);
        target = target with { Set = [(InstanceWitness.RepairIdentity, target.Id), (InstanceWitness.RepairSide, "src"), ("wr:slot", "0")] };
        await CommitWithoutAdoptingAsync(kit, state, target);
        var pending = (await kit.ReadStateAsync())!;
        var localTokens = checkpoint ? local.Checkpoints.Tokens : local.Key.Effect.Tokens;
        var peerWitnesses = checkpoint ? peer.Checkpoints.PeerWitnesses : peer.Key.PeerWitnesses;
        var old = await kit.RawDst.SetMembersAsync(peerWitnesses);
        old.Should().ContainSingle();
        RedisValue replacement = pending.Id + (checkpoint ? "/checkpoint-repair-src-0" : "/repair-src");
        var rolled = false;
        var observed = WithDatabases(kit, WatchRepairReadback(kit.RawSrc, scripts, replacement, PromoteAsync), kit.RawDst);
        var inventory = new SequenceOptions(ReadWitnessRepairInventory: (_, _, _) => Task.FromResult(new WitnessRepairInventory(checkpoint ? [] : [logical], Complete: true)));

        (await observed.FinishRepairAsync(kit.Group, pending, inventory, () => Task.FromResult(true), Ct)).Should().BeFalse();

        rolled.Should().BeTrue();
        (await kit.RawSrc.SetLengthAsync(localTokens)).Should().Be(0);
        (await kit.RawDst.SetMembersAsync(peerWitnesses)).Should().BeEquivalentTo(old);

        async Task PromoteAsync()
        {
            (await kit.RawSrc.SetContainsAsync(localTokens, replacement)).Should().BeTrue();
            kit.Generations.Change(RecordSide.Src);
            await kit.RawSrc.KeyDeleteAsync(localTokens);
            rolled = true;
        }
    }
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_promotion_after_successful_repair_readback_leaves_a_peer_obligation(bool scripts, bool checkpoint)
    {
        await using var kit = await OpenCheckpointedAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "after-readback";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, logical, RecordSide.Src);
        var peer = witness.Keys(kit.Group, logical, RecordSide.Dst);
        if (!checkpoint)
        {
            (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "stale")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var localTokens = checkpoint ? local.Checkpoints.Tokens : local.Key.Effect.Tokens;
        var peerWitnesses = checkpoint ? peer.Checkpoints.PeerWitnesses : peer.Key.PeerWitnesses;
        await kit.RawSrc.KeyDeleteAsync(localTokens);
        var names = kit.Placement.Names(RecordSide.Src);
        var receipt = checkpoint ? names.WitnessShardKey(kit.Group, 0, "checkpoint-repair") : names.WitnessKeyReceipt(logical, peer: false);
        var target = checkpoint ? TwoServerKit.Target(state, state.State, state.Direction) : witness.CreateRepairTarget(state, logical, RecordSide.Src);
        if (checkpoint)
        {
            target = target with { Set = [(InstanceWitness.RepairIdentity, target.Id), (InstanceWitness.RepairSide, "src"), ("wr:slot", "0")] };
        }

        target = target with { Set = [.. target.Set ?? [], (InstanceWitness.EntryCheckpoint, "none:" + target.Id)] };
        await CommitWithoutAdoptingAsync(kit, state, target);
        var pending = (await kit.ReadStateAsync())!;
        var old = await kit.RawDst.SetMembersAsync(peerWitnesses);
        old.Should().ContainSingle();
        RedisValue replacement = pending.Id + (checkpoint ? "/checkpoint-repair-src-0" : "/repair-src");
        var reads = 0;
        var observed = WithDatabases(kit, WatchRepairReadback(kit.RawSrc, scripts, replacement, PromoteAsync, afterReadback: true), kit.RawDst);
        var inventory = new SequenceOptions(ReadWitnessRepairInventory: (_, _, _) => Task.FromResult(new WitnessRepairInventory([], Complete: true)));

        (await observed.FinishRepairAsync(kit.Group, pending, inventory, () => Task.FromResult(true), Ct)).Should().BeTrue();

        reads.Should().Be(checkpoint ? 1 : 2);
        (await kit.RawSrc.SetLengthAsync(localTokens)).Should().Be(0);
        (await kit.RawDst.SetMembersAsync(peerWitnesses)).Should().Equal(replacement);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await witness.ReadAsync(kit.Group, logical, pending with { Durable = true }, Ct)).IsNull.Should().BeTrue();

        async Task PromoteAsync()
        {
            if (++reads == (checkpoint ? 1 : 2))
            {
                (await kit.RawSrc.SetContainsAsync(localTokens, replacement)).Should().BeTrue();
                (await kit.RawDst.SetMembersAsync(peerWitnesses)).Should().BeEquivalentTo(old);
                kit.Generations.Change(RecordSide.Src);
                await kit.RawSrc.KeyDeleteAsync([localTokens, receipt]);
                await kit.RawSrc.StringSetAsync(local.Key.Effect.Data, "rolled-back value");
            }
        }
    }

}
