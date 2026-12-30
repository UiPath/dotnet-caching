using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MoveScriptsExitFenceTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_first_fence_records_the_generation_and_retries_keep_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var fence = new InstanceExitFence(witness);
        var side = RecordSide.Src;
        var keys = witness.ExitCheckpointRecords(kit.Group, side)!.Value;
        await kit.RawSrc.HashSetAsync(keys.Control, [new(StateFields.Id, state.Id), new(StateFields.Ep, state.Ep), new(StateFields.Durable, 1)]);
        await kit.RawSrc.SetAddAsync(keys.Tokens, "own");
        await kit.RawSrc.SetAddAsync(keys.PeerWitnesses, "peer");

        var (receipt, reason) = await fence.FenceAsync(kit.Group, side, state.Id, state.Ep, state.Ep + 1);
        reason.Should().BeNull();
        receipt.Should().NotBeNull();
        receipt!.Ep.Should().Be(state.Ep);
        receipt.Id.Should().Be(state.Id);
        receipt.FencedGeneration.Should().NotBeEmpty().And.Be(receipt.LiveGeneration);
        receipt.Tokens.Should().Equal((RedisValue)"own");
        receipt.PeerWitnesses.Should().Equal((RedisValue)"peer");
        (await kit.RawSrc.HashGetAsync(keys.Control, MoveScripts.ExitFenceEpochField)).Should().Be((RedisValue)(state.Ep + 1));
        (await kit.RawSrc.HashGetAsync(keys.Control, MoveScripts.ExitFenceGenerationField)).Should().Be((RedisValue)receipt.FencedGeneration);

        const string firstGeneration = "first-run:first-replication";
        await kit.RawSrc.HashSetAsync(keys.Control, MoveScripts.ExitFenceGenerationField, firstGeneration);
        var (repeat, repeatReason) = await fence.FenceAsync(kit.Group, side, state.Id, state.Ep, state.Ep + 1);
        repeatReason.Should().BeNull();
        repeat!.FencedGeneration.Should().Be(firstGeneration);
        repeat.LiveGeneration.Should().Be(receipt.LiveGeneration);
        (await kit.RawSrc.HashGetAsync(keys.Control, MoveScripts.ExitFenceGenerationField)).Should().Be((RedisValue)firstGeneration);
    }

    [Theory]
    [InlineData(false, 0, 1, 1)]
    [InlineData(true, 1, 2, 1)]
    [InlineData(true, 0, 1, 0)]
    [InlineData(true, 0, 2, 1)]
    public async Task The_fence_requires_the_expected_durable_control_and_next_epoch(bool rightId, int epochOffset, int fenceOffset, int durable)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var keys = witness.ExitCheckpointRecords(kit.Group, RecordSide.Dst)!.Value;
        await kit.RawDst.HashSetAsync(keys.Control, [new(StateFields.Id, state.Id), new(StateFields.Ep, state.Ep), new(StateFields.Durable, durable)]);

        var (receipt, reason) = await new InstanceExitFence(witness).FenceAsync(
            kit.Group, RecordSide.Dst, rightId ? state.Id : "different", state.Ep + epochOffset, state.Ep + fenceOffset);

        receipt.Should().BeNull();
        reason.Should().NotBeNullOrEmpty();
        (await kit.RawDst.HashExistsAsync(keys.Control, MoveScripts.ExitFenceEpochField)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fenced_control_refuses_every_mutation_and_allows_two_copy_reads(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var initial = await kit.SeedAsync();
        (await kit.RunAsync(initial, TwoServerKit.Target(initial, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, logical, RecordSide.Dst).Key;
        var db = kit.RawDst;
        var commands = witness.ScriptsOf(RecordSide.Dst);
        await db.StringSetAsync(local.Effect.Data, "value");
        await db.StringSetAsync(local.Effect.Fence, "old-fence");
        await db.StringSetAsync(local.Effect.Marker, "present");
        await db.SetAddAsync(local.Effect.Tokens, "present");
        await db.SetAddAsync(local.Proven, ProvenTokens());
        await db.HashSetAsync(local.Effect.Control, [new(StateFields.Ep, state.Ep), new(StateFields.Durable, 1), new(MoveScripts.ExitFenceEpochField, state.Ep + 1)]);

        await AssertMutationsRefusedAsync(commands, local, state, kit.Time);
        var room = await commands.WitnessRoomAsync(local.Effect.Control, local.Effect.Tokens, local.PeerWitnesses, local.Proven, state.Id);
        room.Fenced.Should().BeTrue();
        room.Proven.Should().BeEmpty();
        (await db.SetMembersAsync(local.Proven)).Should().BeEquivalentTo(ProvenTokens());
        (await db.SetMembersAsync(local.Effect.Tokens)).Should().Equal((RedisValue)"present");
        (await db.SetMembersAsync(local.PeerWitnesses)).Should().BeEmpty();
        (await db.KeyExistsAsync(local.Effect.Data.Append(":retired"))).Should().BeFalse();
        (await db.StringGetAsync(local.Effect.Marker)).Should().Be((RedisValue)"present");
        (await db.StringGetAsync(local.Effect.Fence)).Should().Be((RedisValue)"old-fence");
        (await db.StringGetAsync(local.Effect.Data)).Should().Be((RedisValue)"value");
        (await witness.TryReadAsync(kit.Group, logical, state, null, Ct)).Should().Be((RedisValue)"value");

        await db.HashSetAsync(local.Effect.Control, StateFields.Ep, state.Ep + 1);
        var effect = await commands.CheckedEffectAsync(
            local.Effect, CheckedMoveExpectation.Identity(state.Id), "new", MoveScripts.NoExpiry, "resumed", kit.Time, cancellationToken: Ct);
        effect.Outcome.Should().Be(scripts ? CheckedMoveOutcome.Applied : CheckedMoveOutcome.Refused);
    }

    [Fact]
    public async Task A_fence_between_the_room_read_and_watched_take_leaves_proven_tokens_in_place()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(DstScripts: false));
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, kit.LibraryPrefix + "fenced-take", RecordSide.Dst).Key;
        var db = kit.RawDst;
        var control = local.Effect.Control;
        var proven = ProvenTokens();
        await db.HashSetAsync(control, [new(StateFields.Id, state.Id), new(StateFields.Ep, state.Ep)]);
        await db.SetAddAsync(local.Proven, proven);
        var cut = InterceptingProxy.Wrap(db, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                db.HashSet(control, MoveScripts.ExitFenceEpochField, state.Ep + 1);
            }

            return InterceptingProxy.Proceed;
        });
        var commands = kit.DstCapabilities.MoveScriptsOn(cut, "dst");

        var room = await commands.WitnessRoomAsync(control, local.Effect.Tokens, local.PeerWitnesses, local.Proven, state.Id);

        room.Fenced.Should().BeTrue();
        room.Proven.Should().BeEmpty();
        (await db.SetMembersAsync(local.Proven)).Should().BeEquivalentTo(proven);
    }

    [Fact]
    public async Task The_fence_requires_scripts()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: false));
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);

        var (receipt, reason) = await new InstanceExitFence(witness).FenceAsync(kit.Group, RecordSide.Src, state.Id, state.Ep, state.Ep + 1);

        receipt.Should().BeNull();
        reason.Should().Be(MoveScripts.ExitFenceRequiresScripts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_exit_checkpoint_keys_are_the_ones_the_writes_use_under_a_tagged_cluster_source(bool dstCluster)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        const string tag = "{exit-tag}:";
        using var views = MoveViews.Create(kit.RawSrc.WithKeyPrefix(tag), kit.RawDst, kit.SrcPrefix + tag);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster, srcCluster: true);
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "{customer}:value";

        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var keys = witness.ExitCheckpointRecords(kit.Group, side);
            if (dstCluster)
            {
                keys.Should().BeNull();
            }
            else
            {
                keys.Should().Be(witness.Keys(kit.Group, logical, side).Checkpoints);
            }
        }
    }

    [Fact]
    public async Task The_set_and_stream_scripts_refuse_on_a_fenced_control()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var commands = witness.ScriptsOf(RecordSide.Dst);
        var db = kit.RawDst;
        var control = witness.Keys(kit.Group, kit.LibraryPrefix + "fenced-set", RecordSide.Dst).Key.Effect.Control;
        RedisKey set = kit.LibraryPrefix + "fenced-set:members";
        await db.HashSetAsync(control, [new(StateFields.Id, state.Id), new(StateFields.Durable, 1), new(StateFields.Ep, state.Ep), new(MoveScripts.ExitFenceEpochField, state.Ep + 1)]);
        RedisKey stream = kit.LibraryPrefix + "fenced-set:stream";
        await db.SetAddAsync(set, "member");
        await db.StreamAddAsync(stream, "field", "value");
        var exit = MoveScripts.ExitFenced;

        (await commands.SetPresentAsync(set, control, state.Id, DrainSides.Old, "member", MoveScripts.KeepExpiry)).Code.Should().Be(exit);
        (await commands.SetAddAsync(set, control, state.Id, DrainSides.New, "added", MoveScripts.KeepExpiry, otherMayExist: true)).Should().Be(exit);
        (await commands.SetExpireAsync(set, control, state.Id, DrainSides.New, 60_000, otherMayExist: true)).Should().Be(exit);
        (await commands.SetRemoveAsync(set, control, state.Id, DrainSides.New, ["member"])).Should().Be(exit);
        (await commands.SetDiscardAsync(set, control, state.Id, DrainSides.Old, 1)).Should().Be(exit);
        (await commands.StreamAddAsync(stream, control, state.Id, DrainSides.New, null, false, [new("field", "value")])).Code.Should().Be(exit);
        (await commands.StreamRetireAsync(stream, control, state.Id, DrainSides.Old, null, [])).Should().Be(exit);
        (await db.SetMembersAsync(set)).Should().Equal((RedisValue)"member");
        (await db.StreamLengthAsync(stream)).Should().Be(1);
        (await db.KeyTimeToLiveAsync(set)).Should().BeNull();

        await db.HashSetAsync(control, StateFields.Ep, state.Ep + 1);
        (await commands.SetRemoveAsync(set, control, state.Id, DrainSides.New, ["member"])).Should().Be(1);
    }

    [Fact]
    public async Task The_fence_script_itself_refuses_an_epoch_that_is_not_the_next()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var keys = kit.Placement.Witnesses(kit.Generations, kit.Time).ExitCheckpointRecords(kit.Group, RecordSide.Dst)!.Value;
        await kit.RawDst.HashSetAsync(keys.Control, [new(StateFields.Id, state.Id), new(StateFields.Ep, state.Ep), new(StateFields.Durable, 1)]);

        var reply = await kit.RawDst.ScriptEvaluateAsync(MoveScripts.FenceExitScript, [keys.Control, keys.Tokens, keys.PeerWitnesses], [state.Id, state.Ep, state.Ep + 2]);

        ((long)((RedisResult[])reply!)[0]).Should().Be(0);
        (await kit.RawDst.HashExistsAsync(keys.Control, MoveScripts.ExitFenceEpochField)).Should().BeFalse();
    }

    [Fact]
    public async Task A_fenced_control_with_no_epoch_counts_as_fenced()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, kit.LibraryPrefix + "no-epoch", RecordSide.Dst).Key.Effect;
        await kit.RawDst.KeyDeleteAsync(local.Control);
        await kit.RawDst.HashSetAsync(local.Control, [new(StateFields.Id, state.Id), new(MoveScripts.ExitFenceEpochField, 1)]);
        await kit.RawDst.SetAddAsync(local.Tokens, "present");

        (await witness.ScriptsOf(RecordSide.Dst).CheckWitnessTokenResultAsync(local.Control, local.Tokens, state.Id, "present")).Should().Be(MoveScripts.ExitFenced);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_witness_write_tells_another_identity_from_a_full_set(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var initial = await kit.SeedAsync();
        (await kit.RunAsync(initial, TwoServerKit.Target(initial, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, kit.LibraryPrefix + "witness-codes", RecordSide.Dst).Key;
        var commands = witness.ScriptsOf(RecordSide.Dst);
        await kit.RawDst.SetAddAsync(local.PeerWitnesses, [.. Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"held-{i}")]);

        (await commands.WriteWitnessResultAsync(local.Effect.Control, local.PeerWitnesses, "older", ["new"])).Should().Be(MoveScripts.IdentityMismatch);
        (await commands.WriteWitnessResultAsync(local.Effect.Control, local.PeerWitnesses, state.Id, ["new"])).Should().Be(MoveScripts.ExpectationFailed);
    }

    internal static RedisValue[] ProvenTokens() => [.. Enumerable.Range(0, MoveScripts.CompactAt).Select(i => (RedisValue)$"proven-{i}")];

    private static async Task AssertMutationsRefusedAsync(MoveScripts commands, InstanceKeyRecords local, StateRecord state, TimeProvider time)
    {
        var id = state.Id;
        var keys = local.Effect;
        var exit = MoveScripts.ExitFenced;
        var effect = await commands.CheckedEffectAsync(keys, CheckedMoveExpectation.Identity(id), "replaced", MoveScripts.NoExpiry, "new", time, cancellationToken: Ct);
        effect.Outcome.Should().Be(CheckedMoveOutcome.Refused);
        effect.ContractError.Should().Be(InstanceWriteResult.ExitFenced);
        (await commands.WriteWitnessResultAsync(keys.Control, local.PeerWitnesses, id, ["new"])).Should().Be(exit);
        (await commands.CheckWitnessTokenResultAsync(keys.Control, keys.Tokens, id, "present")).Should().Be(exit);
        (await commands.CheckWitnessTokenResultAsync(keys.Control, keys.Tokens, id, "present", local.Proven)).Should().Be(exit);
        (await commands.ReturnProvenResultAsync(keys.Control, local.Proven, id, ["new"])).Should().Be(exit);
        (await commands.RetireTokensResultAsync(keys.Control, keys.Tokens, local.TokenDigest, local.Proven, default, id, ["present"])).Should().Be(exit);
        (await commands.InstanceCaptureAsync(keys, new WitnessIndex(local.TokenDigest.Append(":index"), "fenced"), id, "nonce", 60_000)).Code.Should().Be(exit);
        var publish = new InstancePublication("old-fence", "replaced", MoveScripts.NoExpiry, 0, false, "new-fence", 60_000, "new", MoveScripts.NoExpiry, []);
        (await commands.InstancePublishAsync(keys, local.PeerWitnesses, id, publish, new WitnessIndex(local.TokenDigest.Append(":index"), "fenced"))).Should().Be(exit);
        (await commands.InstanceUnmarkAsync(keys.Control, keys.Marker, id, "present")).Should().Be(exit);
        RedisKey[] remove = [keys.Tokens, keys.Data, keys.Fence, keys.Marker];
        var receipt = keys.Data.Append(":repair-receipt");
        (await commands.ApplyWitnessRepairAsync(keys.Control, receipt, state, "repair-", remove, "repair-token")).Should().BeFalse();
        (await commands.ApplyKeyRepairBatchAsync(keys.Control, state, "repair-", "repair-token", [new(receipt, remove, local.TokenDigest)])).Should().BeFalse();
        (await commands.ReplaceRepairWitnessesAsync(keys.Control, local.PeerWitnesses, receipt, state, "repair-", "repair-token")).Should().BeFalse();
        (await commands.RetireWitnessAsync(keys.Control, new WitnessIndex(local.TokenDigest.Append(":index"), "fenced"), id, remove)).Should().BeFalse();
        var checkpoint = new CheckpointKeys(keys.Control, keys.Tokens, local.PeerWitnesses, keys.Data.Append(":retired"));
        (await commands.RetireCheckpointAsync(checkpoint, id, tokens: false)).Should().BeFalse();
        (await commands.RetireCheckpointAsync(checkpoint, id, tokens: true)).Should().BeFalse();
    }
}
