using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The keys an operator allowed to stay are written once to the move's record on both servers by its start. The mover reads them from that record, so a node whose own settings lack them still leaves them alone.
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

        (await kit.AllowedRecords.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, keep))).Should().Be((RedisValue)"kept");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, keep))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "c1:late"))).Should().Be((RedisValue)"late");
    }

    [Fact]
    public async Task A_copying_state_recreated_after_its_hash_was_lost_goes_on_with_the_same_keys_read_from_the_record()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: true, DstScripts: true));
        var keep = kit.LibraryPrefix + "c1:keep";
        var move = kit.LibraryPrefix + "c1:move";
        var allowed = "v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(kit.SrcPrefix + (string)Data(kit, RecordSide.Src, keep)!));
        var seeded = await kit.SeedAsync();
        await kit.WriteAllowedAsync(keys: (allowed, "v1:"));
        var copying = TwoServerKit.Target(seeded, KeyMoveStates.Copying) with { NPop = 1 };
        (await kit.RunAsync(seeded, copying)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, keep), "kept");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, move), "moved");
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var recreated = await InstanceRecoveryKit.Over(kit).StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(copying.State, copying.Direction, copying.Ep, copying.Id)], ["c1"], null, Ct);

        recreated.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawDst.HashGetAllAsync(kit.StateKey)).Select(entry => (string)entry.Name!).Should().NotContain(["ak:src", "ak:dst"], "recovery never writes the allowed keys into the state");

        // A recreated state carries the operator hold; the test releases it, so only the stored keys can stop the pass.
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.HoldOp);
        await AcknowledgeAsync(kit);
        await Run(kit).UntilAsync(InstanceMoverStepKind.Drained);
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, move))).Should().Be((RedisValue)"moved", "the pass is not refused for a missing set");
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, keep))).Should().Be((RedisValue)"kept");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, keep))).Should().BeFalse("the set the start approved still holds");
    }

    [Theory]
    [InlineData(true, "")]
    [InlineData(false, "")]
    [InlineData(true, "sum")]
    [InlineData(false, "src")]
    [InlineData(false, "garbage")]
    public async Task A_missing_or_differing_record_on_either_server_makes_the_mover_touch_nothing_and_say_so(bool onSource, string change)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var key = kit.LibraryPrefix + "c1:any";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v");
        await ChangeRecordAsync(kit, onSource ? RecordSide.Src : RecordSide.Dst, change);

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
    [InlineData("")]
    public async Task A_pass_under_way_is_dropped_when_the_record_stops_reading_and_the_mover_says_so(string change)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        for (var i = 0; i < 5; i++)
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k" + i), "v");
        }

        var run = Run(kit);
        (await run.Mover.RunOnceAsync(Ct)).Kind.Should().NotBe(InstanceMoverStepKind.Waiting, "the pass begins with a readable record");
        await ChangeRecordAsync(kit, RecordSide.Src, change);

        var after = await CopiedAsync(kit);
        for (var i = 0; i < 5; i++)
        {
            (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Waiting);
        }

        (await CopiedAsync(kit)).Should().Be(after, "the pass the record no longer backs copies nothing more");
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.AllowedKeysAlert);
    }

    [Fact]
    public async Task A_state_that_still_holds_the_old_allowed_key_fields_but_has_no_record_is_refused_with_the_abort_reason()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry("ak:src", "v1:"), new HashEntry("ak:dst", "v1:")]);
        await kit.AllowedRecords.DeleteAsync(kit.Group, Ct);

        var step = await Run(kit).Mover.RunOnceAsync(Ct);

        step.Kind.Should().Be(InstanceMoverStepKind.Waiting);
        step.Reason.Should().Be(InstanceMover.AllowedKeysWait);
    }

    [Fact]
    public async Task The_start_writes_one_identical_record_to_both_servers_replacing_what_an_unfinished_start_left_and_no_later_transition_writes_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        await kit.WriteAllowedAsync(7, ("v1:CC", "v1:"));
        var input = new InstanceMoveGateInput(default!, default!, default!, [], [], [], default!, default!, true, true, kit.Time) { AllowedRecords = kit.AllowedRecords, ApprovedAllowedKeys = ("v1:AA", "v1:BB") };
        var start = TwoServerKit.Target(seeded);

        (await StageDriver.WriteAllowedKeysAsync(kit.Group, start, input, Ct)).Should().BeTrue();

        var src = await kit.RawSrc.HashGetAllAsync(kit.AllowedKey(RecordSide.Src));
        var dst = await kit.RawDst.HashGetAllAsync(kit.AllowedKey(RecordSide.Dst));
        src.ToDictionary(entry => (string)entry.Name!, entry => (string)entry.Value!).Should().BeEquivalentTo(dst.ToDictionary(entry => (string)entry.Name!, entry => (string)entry.Value!), "both servers hold the same record");
        InstanceAllowedKeys.FromRecord(dst)!.Signature.Should().Be("AA|BB", "the record of the unfinished start is replaced");
        dst.Single(entry => entry.Name == InstanceAllowedKeys.MoveField).Value.Should().Be((RedisValue)(start.MoveId ?? start.Ep));

        await kit.AllowedRecords.DeleteAsync(kit.Group, Ct);
        var copying = TwoServerKit.Target(seeded with { State = KeyMoveStates.Preparing, Direction = MoverPasses.Forward, NPop = 0 }, KeyMoveStates.Copying) with { NPop = 1 };
        (await StageDriver.WriteAllowedKeysAsync(kit.Group, copying, input, Ct)).Should().BeTrue();
        (await kit.RawDst.KeyExistsAsync(kit.AllowedKey(RecordSide.Dst))).Should().BeFalse("only the start writes the record");
        (await kit.RawSrc.KeyExistsAsync(kit.AllowedKey(RecordSide.Src))).Should().BeFalse();
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, true, false, true)]
    [InlineData(KeyMoveStates.Off, false, false, false)]
    [InlineData(KeyMoveStates.Done, true, true, true)]
    [InlineData(KeyMoveStates.Done, true, false, false)]
    [InlineData(KeyMoveStates.Copying, true, true, false)]
    [InlineData(KeyMoveStates.Preparing, true, true, false)]
    public async Task The_record_goes_when_the_state_is_back_at_off_or_the_sweep_of_a_finished_move_is_confirmed_and_never_before(string stage, bool durable, bool confirmed, bool over)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var state = seeded with { State = stage, Durable = durable, Swept = stage == KeyMoveStates.Done && confirmed ? seeded.Id : string.Empty };

        StageDriver.AllowedKeysAreOver(state, confirmed).Should().Be(over);

        if (over)
        {
            await kit.AllowedRecords.DeleteAsync(kit.Group, Ct);
            (await kit.RawDst.KeyExistsAsync(kit.AllowedKey(RecordSide.Dst))).Should().BeFalse();
            (await kit.RawSrc.KeyExistsAsync(kit.AllowedKey(RecordSide.Src))).Should().BeFalse();
        }
    }

    private static async Task ChangeRecordAsync(TwoServerKit kit, RecordSide side, string change)
    {
        var raw = side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
        switch (change)
        {
            case "":
                await raw.KeyDeleteAsync(kit.AllowedKey(side));
                break;
            case "garbage":
                await raw.HashSetAsync(kit.AllowedKey(side), "src", "garbage");
                break;
            default:
                await raw.HashSetAsync(kit.AllowedKey(side), change, change == "sum" ? "00" : "v1:CC");
                break;
        }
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
        await kit.WriteAllowedAsync(keys: side == RecordSide.Src ? (value, "v1:") : ("v1:", value));
    }
}
