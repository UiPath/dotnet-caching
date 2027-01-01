using System.Collections.Concurrent;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_fenced_first_side_refuses_a_copied_write_without_taking_proven_tokens(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-room";
        var side = reverse ? RecordSide.Dst : RecordSide.Src;
        var local = Records(kit, side, logical);
        var db = Raw(kit, side);
        var proven = MoveScriptsExitFenceTests.ProvenTokens();
        await db.SetAddAsync(local.Proven, proven);
        await db.HashSetAsync(local.Effect.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1);

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "value", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced));
        (await db.SetMembersAsync(local.Proven)).Should().BeEquivalentTo(proven);
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().BeFalse();
    }

    // With scripts, a write that starts on the source asks no side first: the next test has it.
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_fence_on_the_second_side_alone_still_refuses_the_write_before_any_step(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-second";
        var first = reverse ? RecordSide.Dst : RecordSide.Src;
        var second = reverse ? RecordSide.Src : RecordSide.Dst;
        var proven = MoveScriptsExitFenceTests.ProvenTokens();
        await Raw(kit, first).SetAddAsync(Records(kit, first, logical).Proven, proven);
        await Raw(kit, second).HashSetAsync(Records(kit, second, logical).Effect.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1);

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "value", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced));
        (await Raw(kit, first).SetMembersAsync(Records(kit, first, logical).Proven)).Should().BeEquivalentTo(proven);
        (await Raw(kit, first).KeyExistsAsync(Records(kit, first, logical).Effect.Tokens)).Should().BeFalse();
        (await Raw(kit, second).KeyExistsAsync(Records(kit, second, logical).Effect.Tokens)).Should().BeFalse();
    }

    // The exit fences the source first, so only a source that lost its fence, or a lift that reached it first, leaves the destination fenced alone.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fence_on_the_destination_alone_leaves_the_write_unknown_and_the_next_one_lands(bool delete)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-destination";
        var control = Records(kit, RecordSide.Dst, logical).Effect.Control;
        var reported = new List<RecordSide>();
        var writer = Writer(kit, report: (_, _, side) => reported.Add(side));
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v0", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        await kit.RawDst.HashSetAsync(control, MoveScripts.ExitFenceEpochField, state.Ep + 1);

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, delete ? RedisValue.Null : "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ExitFenced));
        await kit.RawDst.HashDeleteAsync(control, MoveScripts.ExitFenceEpochField);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v0", "the write is not acknowledged");
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
        reported.Should().BeEmpty();
    }

    // Nothing retires the source token of such a write, so only the first one may leave it.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Writes_that_only_the_destination_stops_ask_it_first_after_the_first_one(bool fenced)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "stopped-again";
        var control = Records(kit, RecordSide.Dst, logical).Effect.Control;
        var tokens = Records(kit, RecordSide.Src, logical).Effect.Tokens;
        var (src, dst) = (new ConcurrentQueue<string>(), new ConcurrentQueue<string>());
        var writer = Writer(kit, ScriptsOn(kit.RawSrc, src), ScriptsOn(kit.RawDst, dst));
        var reason = fenced ? InstanceWriteResult.ExitFenced : InstanceWriteResult.IdentityChanged;
        await kit.RawDst.HashSetAsync(control, fenced ? MoveScripts.ExitFenceEpochField : StateFields.Id, fenced ? state.Ep + 1 : "newer");

        var results = new List<InstanceWriteResult>();
        for (var run = 0; run < 4; run++)
        {
            results.Add(await writer.WriteAsync(kit.Group, logical, OriginBacked, state, $"v{run}", MoveScripts.NoExpiry, Ct));
        }

        using var scope = new AssertionScope();
        results[0].Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, reason));
        results.Skip(1).Should().AllBeEquivalentTo(new InstanceWriteResult(InstanceWriteOutcome.NotSent, reason));
        (await kit.RawSrc.SetLengthAsync(tokens)).Should().Be(1);
        if (fenced)
        {
            await kit.RawDst.HashDeleteAsync(control, MoveScripts.ExitFenceEpochField);
        }
        else
        {
            await kit.RawDst.HashSetAsync(control, StateFields.Id, state.Id);
        }

        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "open", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        src.Clear();
        dst.Clear();
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "after", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (src.Count, dst.Count).Should().Be((WriteScripts, WriteScripts), "the destination takes writes again, so no write asks first");
    }

    [Fact]
    public async Task Writes_that_the_destination_does_not_answer_ask_it_first_after_the_first_one()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "silent";
        var tokens = Records(kit, RecordSide.Src, logical).Effect.Tokens;
        var (src, dst) = (new ConcurrentQueue<string>(), new ConcurrentQueue<string>());
        var silent = true;
        var target = InterceptingProxy.Wrap(ScriptsOn(kit.RawDst, dst), (method, _) =>
            silent && method.Name == nameof(IDatabase.ScriptEvaluateAsync) ? Task.FromException<RedisResult>(Sent(NoReply)) : InterceptingProxy.Proceed);
        var writer = Writer(kit, ScriptsOn(kit.RawSrc, src), target);

        var outcomes = new List<InstanceWriteOutcome>();
        for (var run = 0; run < 4; run++)
        {
            outcomes.Add((await writer.WriteAsync(kit.Group, logical, OriginBacked, state, $"v{run}", MoveScripts.NoExpiry, Ct)).Outcome);
        }

        using var scope = new AssertionScope();
        outcomes.Should().Equal(InstanceWriteOutcome.Unknown, InstanceWriteOutcome.NotSent, InstanceWriteOutcome.NotSent, InstanceWriteOutcome.NotSent);
        (await kit.RawSrc.SetLengthAsync(tokens)).Should().Be(1, "nothing retires the token of a write that stopped after its first step");
        silent = false;
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "open", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        src.Clear();
        dst.Clear();
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "after", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (src.Count, dst.Count).Should().Be((WriteScripts, WriteScripts), "the destination answers again, so no write asks first");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fenced_unmark_leaves_a_marked_write_unknown(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-unmark";
        var marked = reverse ? RecordSide.Src : RecordSide.Dst;
        var local = Records(kit, marked, logical).Effect;
        var cut = BeforeUnmark(Raw(kit, marked), local, () => Raw(kit, marked).HashSet(local.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1));
        var writer = marked == RecordSide.Src ? Writer(kit, src: cut) : Writer(kit, dst: cut);

        var result = await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, "value", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ExitFenced));
        (await Raw(kit, marked).KeyExistsAsync(local.Marker)).Should().BeTrue();
    }

    [Fact]
    public async Task A_fenced_unmark_refuses_the_marker_cleanup()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-cleanup";
        var dst = Records(kit, RecordSide.Dst, logical).Effect;
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Marker, "m1");
        var cut = BeforeUnmark(kit.RawDst, dst, () => kit.RawDst.HashSet(dst.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1));

        (await Witness(kit, dst: cut).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().Be(InstancePromotionOutcome.Refused);

        (await kit.RawDst.StringGetAsync(dst.Marker)).Should().Be((RedisValue)"m1");
    }

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    public async Task A_fence_after_the_first_effect_leaves_the_write_unknown_and_the_group_open(bool scripts, bool reverse, bool peer)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "fenced-proof";
        var first = reverse ? RecordSide.Dst : RecordSide.Src;
        var other = reverse ? RecordSide.Src : RecordSide.Dst;
        var fenced = peer ? other : first;
        var control = Records(kit, fenced, logical).Effect.Control;
        var reports = new List<RecordSide>();
        var cut = AtCall(Raw(kit, first), 1, after: async () => await Raw(kit, fenced).HashSetAsync(control, MoveScripts.ExitFenceEpochField, state.Ep + 1));
        var writer = first == RecordSide.Src
            ? Writer(kit, src: cut, report: (_, _, side) => reports.Add(side))
            : Writer(kit, dst: cut, report: (_, _, side) => reports.Add(side));

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "value", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ExitFenced));
        (await Raw(kit, first).SetLengthAsync(Records(kit, first, logical).Effect.Tokens)).Should().Be(1);
        reports.Should().BeEmpty();
        await Raw(kit, fenced).HashDeleteAsync(control, MoveScripts.ExitFenceEpochField);
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "retry", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    // Runs the work right before the unmark script of this key's marker, the only script sent with exactly the control and the marker.
    private static IDatabase BeforeUnmark(IDatabase database, CheckedMoveKeys keys, Action work) => InterceptingProxy.Wrap(database, (method, args) =>
    {
        if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string, RedisKey[] { Length: 2 } sent, ..] && sent[0] == keys.Control && sent[1] == keys.Marker)
        {
            work();
        }

        return InterceptingProxy.Proceed;
    });
}
