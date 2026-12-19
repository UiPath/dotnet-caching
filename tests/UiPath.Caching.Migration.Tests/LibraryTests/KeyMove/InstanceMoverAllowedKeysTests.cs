using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The keys an operator allowed to stay are stored with the move by its start. The mover reads them from the state record, so a node whose own settings lack them still leaves them alone.
public sealed partial class InstanceMoverTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_key_the_stored_record_allows_is_never_copied_or_deleted_by_a_node_that_does_not_know_it_forward_or_in_reverse(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var keep = kit.LibraryPrefix + "c1:keep";
        var move = kit.LibraryPrefix + "c1:move";
        await Raw(kit, source).StringSetAsync(Data(kit, source, keep), "kept");
        await Raw(kit, source).StringSetAsync(Data(kit, source, move), "moved");
        await StoreAllowedAsync(kit, source, Data(kit, source, keep));

        // This node has no settings at all; what it knows of the allowed keys is the record.
        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);

        (await Raw(kit, target).StringGetAsync(Data(kit, target, move))).Should().Be((RedisValue)"moved");
        (await Raw(kit, source).StringGetAsync(Data(kit, source, keep))).Should().Be((RedisValue)"kept", "the allowed key is not deleted");
        (await Raw(kit, target).KeyExistsAsync(Data(kit, target, keep))).Should().BeFalse("the allowed key is not copied");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_key_the_record_allows_on_the_side_a_copy_writes_to_is_not_overwritten(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var both = kit.LibraryPrefix + "c1:both";
        await Raw(kit, source).StringSetAsync(Data(kit, source, both), "from-source");
        await Raw(kit, target).StringSetAsync(Data(kit, target, both), "the-allowed-key");
        await StoreAllowedAsync(kit, target, Data(kit, target, both));

        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);

        (await Raw(kit, target).StringGetAsync(Data(kit, target, both))).Should().Be((RedisValue)"the-allowed-key");
        (await Raw(kit, source).StringGetAsync(Data(kit, source, both))).Should().Be((RedisValue)"from-source");
    }

    [Fact]
    public async Task The_stored_set_survives_a_restart_because_a_new_mover_reads_it_again_from_the_record()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var keep = kit.LibraryPrefix + "c1:keep";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, keep), "kept");
        await StoreAllowedAsync(kit, RecordSide.Src, Data(kit, RecordSide.Src, keep));
        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:late"), "late");

        // A node that restarted builds a new mover over the same record.
        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);

        InstanceAllowedKeys.Persisted(await kit.ReadStateAsync()).Should().NotBeNull();
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, keep))).Should().Be((RedisValue)"kept");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, keep))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "c1:late"))).Should().Be((RedisValue)"late");
    }

    [Fact]
    public async Task A_copying_state_recreated_after_its_hash_was_lost_keeps_the_stored_keys_for_the_next_mover_pass()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: true, DstScripts: true));
        var keep = kit.LibraryPrefix + "c1:keep";
        var move = kit.LibraryPrefix + "c1:move";
        var allowed = "v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(kit.SrcPrefix + (string)Data(kit, RecordSide.Src, keep)!));
        var seeded = await kit.SeedAsync();
        var copying = TwoServerKit.Target(seeded, KeyMoveStates.Copying) with { NPop = 1, Set = [(StateFields.AllowedKeysSource, allowed), (StateFields.AllowedKeysDestination, "v1:")] };
        (await kit.RunAsync(seeded, copying)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, keep), "kept");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, move), "moved");
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var recreated = await InstanceRecoveryKit.Over(kit).StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(copying.State, copying.Direction, copying.Ep, copying.Id)], ["c1"], null, Ct);

        recreated.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);

        // A recreated state carries the operator hold; the test releases it, so only the stored keys can stop the pass.
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.HoldOp);
        await AcknowledgeAsync(kit);
        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, move))).Should().Be((RedisValue)"moved", "the pass is not refused for a missing set");
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, keep))).Should().Be((RedisValue)"kept");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, keep))).Should().BeFalse("the set the start approved still holds");
    }

    [Theory]
    [InlineData(StateFields.AllowedKeysSource, null)]
    [InlineData(StateFields.AllowedKeysDestination, null)]
    [InlineData(StateFields.AllowedKeysSource, "garbage")]
    [InlineData(StateFields.AllowedKeysDestination, "v1:zz")]
    public async Task A_record_with_no_readable_allowed_keys_makes_the_mover_touch_nothing_and_say_so(string field, string? value)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var key = kit.LibraryPrefix + "c1:any";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v");
        if (value is null)
        {
            await kit.RawDst.HashDeleteAsync(kit.StateKey, field);
        }
        else
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, field, value);
        }

        var run = Run(kit);
        for (var i = 0; i < 20; i++)
        {
            (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Waiting);
        }

        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, key))).Should().Be((RedisValue)"v");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, key))).Should().BeFalse();
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.AllowedKeysAlert);
    }

    [Theory]
    [InlineData("garbage")]
    [InlineData(null)]
    public async Task A_pass_under_way_is_dropped_when_the_stored_keys_stop_reading_and_the_mover_says_so(string? value)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        for (var i = 0; i < 5; i++)
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k" + i), "v");
        }

        var run = Run(kit);
        (await run.Mover.RunOnceAsync(Ct)).Kind.Should().NotBe(InstanceMoverStepKind.Waiting, "the pass begins with a readable record");
        if (value is null)
        {
            await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.AllowedKeysSource);
        }
        else
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.AllowedKeysSource, value);
        }

        var after = await CopiedAsync(kit);
        for (var i = 0; i < 5; i++)
        {
            (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Waiting);
        }

        (await CopiedAsync(kit)).Should().Be(after, "the pass the stored keys no longer back copies nothing more");
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.AllowedKeysAlert);
    }

    // The start's record: the exact physical keys of one side, in the form the stored value takes.
    private static async Task<int> CopiedAsync(TwoServerKit kit)
    {
        var copied = 0;
        for (var i = 0; i < 5; i++)
        {
            copied += await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "c1:k" + i)) ? 1 : 0;
        }

        return copied;
    }
    private static async Task StoreAllowedAsync(TwoServerKit kit, RecordSide side, RedisKey physical)
    {
        var value = "v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes((side == RecordSide.Src ? kit.SrcPrefix : kit.DstPrefix) + (string)physical!));
        await kit.RawDst.HashSetAsync(kit.StateKey, side == RecordSide.Src ? StateFields.AllowedKeysSource : StateFields.AllowedKeysDestination, value);
    }
}
