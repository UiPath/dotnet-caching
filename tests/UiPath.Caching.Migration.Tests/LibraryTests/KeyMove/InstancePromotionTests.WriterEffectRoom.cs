using System.Collections.Concurrent;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The room check and the take of the proven tokens inside the effect script of each step.
public sealed partial class InstancePromotionTests
{
    // Per server: the effect, its CHK and the WIT of the other side's effect.
    private const int WriteScripts = 3;

    // Per server before them: the room check of a write that starts on the destination.
    private const int RoomScripts = 1;

    // Per server on top of them: the retire of its peer witnesses and of its own tokens.
    private const int CompactionScripts = 2;

    private const string NoConnection = "No connection is active/available to service this operation.";
    private const string EvalRefusedReply = "NOPERM this user has no permissions to run the 'eval' command";
    private const string EvalUnknownReply = "ERR unknown command 'eval'";

    // The side of the first or the last effect, its token set or its set of peer witnesses, and how many members short of full the set is.
    public static TheoryData<bool, bool, bool, int> SetsNearTheCap
    {
        get
        {
            var data = new TheoryData<bool, bool, bool, int>();
            foreach (var reverse in new[] { false, true })
            {
                foreach (var last in new[] { false, true })
                {
                    foreach (var witnesses in new[] { false, true })
                    {
                        foreach (var free in new[] { 2, 1, 0 })
                        {
                            data.Add(reverse, last, witnesses, free);
                        }
                    }
                }
            }

            return data;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_write_runs_three_scripts_on_each_server_and_a_room_check_only_when_it_starts_on_the_destination(bool reverse, bool delete)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "three-scripts";
        var (src, dst) = (new ConcurrentQueue<string>(), new ConcurrentQueue<string>());

        (await Writer(kit, ScriptsOn(kit.RawSrc, src), ScriptsOn(kit.RawDst, dst)).WriteAsync(kit.Group, logical, OriginBacked, state, delete ? RedisValue.Null : "v1", MoveScripts.NoExpiry, Ct))
            .Should().Be(InstanceWriteResult.Applied);

        var scripts = WriteScripts + (reverse ? RoomScripts : 0);
        (src.Count, dst.Count).Should().Be((scripts, scripts));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_takes_the_due_proven_tokens_and_not_its_own(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "taken-by-effect";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var before = await TokensAsync(kit, logical);
        var (src, dst) = (new ConcurrentQueue<string>(), new ConcurrentQueue<string>());

        (await Writer(kit, ScriptsOn(kit.RawSrc, src), ScriptsOn(kit.RawDst, dst)).WriteAsync(kit.Group, logical, OriginBacked, state, "compacting", MoveScripts.NoExpiry, Ct))
            .Should().Be(InstanceWriteResult.Applied);

        using var scope = new AssertionScope();
        var scripts = WriteScripts + CompactionScripts + (reverse ? RoomScripts : 0);
        (src.Count, dst.Count).Should().Be((scripts, scripts));
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var records = Records(kit, side, logical);
            var own = (await Raw(kit, side).SetMembersAsync(records.Effect.Tokens)).Should().ContainSingle().Which;
            before.Should().NotContain(own);
            (await Raw(kit, side).SetMembersAsync(records.Proven)).Should().Equal(own);
        }

        await ShouldMirrorAsync(kit, logical);
    }

    // The second writer runs whole after the first one's effect on the source and before its effect on the destination. One write short of due, the proof of the second writer makes the destination due.
    [Theory]
    [InlineData(MoveScripts.CompactAt)]
    [InlineData(MoveScripts.CompactAt - 1)]
    public async Task A_take_on_the_second_side_after_a_whole_other_write_keeps_the_evidence_of_both(int proven)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "second-side-take";
        var reported = new List<RecordSide>();
        for (var write = 0; write < proven; write++)
        {
            (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, $"v{write}", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        }

        var between = AtCall(kit.RawDst, WriterBumpCall, before: async () =>
            (await Writer(kit, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "second", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied));

        var result = await Writer(kit, dst: between, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "first", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            (await Raw(kit, side).SetLengthAsync(Records(kit, side, logical).Effect.Tokens)).Should().BeInRange(1, 2);
        }

        await ShouldMirrorAsync(kit, logical);
        (await Witness(kit, report: (_, _, side) => reported.Add(side)).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"first", "its effect on the destination came last");
        reported.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stage_change_between_the_two_effects_gives_back_what_the_first_one_took(bool fenced)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "changed-between";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        var between = AtCall(kit.RawDst, WriterBumpCall, before: () =>
            kit.RawDst.HashSetAsync(n.Effect.Control, fenced ? MoveScripts.ExitFenceEpochField : StateFields.Id, fenced ? state.Ep + 1 : "newer"));

        var result = await Writer(kit, dst: between).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, fenced ? InstanceWriteResult.ExitFenced : InstanceWriteResult.IdentityChanged));
        (await kit.RawSrc.SetMembersAsync(l.Proven)).Should().BeEquivalentTo(await kit.RawSrc.SetMembersAsync(l.Effect.Tokens)).And.HaveCount(MoveScripts.CompactAt + 1);
        (await kit.RawDst.SetLengthAsync(n.Proven)).Should().Be(MoveScripts.CompactAt, "the second effect took nothing");
    }

    // An exit fences the source first and the destination after it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_that_starts_on_the_destination_changes_nothing_while_only_the_source_is_fenced(bool delete)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "source-fenced";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, "v0");
        await kit.RawSrc.HashSetAsync(l.Effect.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1);

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, delete ? RedisValue.Null : "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced));
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be((RedisValue)"v0");
        (await TokensAsync(kit, logical)).Should().BeEmpty();
    }

    // Every command after the first effect, by the side it goes to and its number there, with the failure that stops the write at it. A command that fails does not run.
    [Theory]
    [InlineData(false, WriterSourceWitnessCall, false)]
    [InlineData(false, WriterSourceWitnessCall, true)]
    [InlineData(true, WriterSourceCheckCall, false)]
    [InlineData(true, WriterSourceCheckCall, true)]
    [InlineData(false, WriterBumpCall, false)]
    [InlineData(false, WriterBumpCall, true)]
    [InlineData(true, WriterSourceCheckCall + 1, false)]
    [InlineData(true, WriterSourceCheckCall + 1, true)]
    [InlineData(false, WriterBumpCall + 1, false)]
    [InlineData(false, WriterBumpCall + 1, true)]
    public async Task A_write_that_stops_after_a_take_gives_every_taken_token_back(bool onSource, int call, bool cancelled)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "stopped-after-take";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        var (src, dst) = (await kit.RawSrc.SetMembersAsync(l.Proven), await kit.RawDst.SetMembersAsync(n.Proven));
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var stopped = cancelled
            ? AtCall(Raw(kit, side), call, before: () => caller.CancelAsync())
            : NoReplyAtCall(Raw(kit, side), call);

        var result = await Writer(kit, src: onSource ? stopped : null, dst: onSource ? null : stopped)
            .WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, caller.Token);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawSrc.SetMembersAsync(l.Proven)).Should().Contain(src).And.HaveCountGreaterThanOrEqualTo(MoveScripts.CompactAt);
        (await kit.RawDst.SetMembersAsync(n.Proven)).Should().Contain(dst).And.HaveCountGreaterThanOrEqualTo(MoveScripts.CompactAt);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_lost_reply_of_an_effect_that_took_tokens_leaves_them_in_both_sets_and_later_writes_land(bool firstEffect)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-take";
        var reported = new List<RecordSide>();
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var side = firstEffect ? RecordSide.Src : RecordSide.Dst;
        var (own, peer) = (Records(kit, side, logical), Records(kit, firstEffect ? RecordSide.Dst : RecordSide.Src, logical));
        var taken = await Raw(kit, side).SetMembersAsync(own.Proven);
        var lost = AtCall(Raw(kit, side), firstEffect ? CompactingSourceEffectCall : WriterBumpCall, after: () => throw Sent(NoReply));

        var result = await Writer(kit, src: firstEffect ? lost : null, dst: firstEffect ? null : lost).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, NoReply));
        (await Raw(kit, side).KeyExistsAsync(own.Proven)).Should().BeFalse();
        (await Raw(kit, side).SetMembersAsync(own.Effect.Tokens)).Should().Contain(taken).And.HaveCount(MoveScripts.CompactAt + 1);
        (await Raw(kit, firstEffect ? RecordSide.Dst : RecordSide.Src).SetMembersAsync(peer.PeerWitnesses)).Should().Contain(taken);
        await FillProvenAsync(Writer(kit, report: (_, _, rolled) => reported.Add(rolled)), kit, state, logical, OriginBacked);
        (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "last", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await Witness(kit, report: (_, _, rolled) => reported.Add(rolled)).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"last");
        reported.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_at_the_token_cap_leaves_the_first_side_or_ends_unknown_after_it(bool firstFull)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "delete-at-the-cap";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        await FillAsync(firstFull ? kit.RawSrc : kit.RawDst, firstFull ? l.Effect.Tokens : n.Effect.Tokens);
        var writer = Writer(kit);

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, RedisValue.Null, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(firstFull ? InstanceWriteOutcome.Busy : InstanceWriteOutcome.Unknown, CheckedMoveResult.TokenCapacity));
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Data)).Should().Be(firstFull);
        (await writer.WriteAsync(kit.Group, kit.LibraryPrefix + "beside-the-cap", OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    // The witness of the first effect is in the last side's set before the last effect runs, so only the first effect needs room for a witness that comes later.
    // A write that starts on the destination asks both sides first, so it is refused before it changes either of them.
    [Theory]
    [MemberData(nameof(SetsNearTheCap))]
    public async Task A_write_near_the_cap_lands_while_each_set_takes_one_more(bool reverse, bool last, bool witnesses, int free)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "near-the-cap";
        var (first, second) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, first).StringSetAsync(Records(kit, first, logical).Effect.Data, "v0");
        var filled = last ? second : first;
        var records = Records(kit, filled, logical);
        var set = witnesses ? records.PeerWitnesses : records.Effect.Tokens;
        await Raw(kit, filled).SetAddAsync(set, [.. Enumerable.Range(0, MoveScripts.WitnessTokenLimit - free).Select(i => (RedisValue)$"held-{i}")]);
        var writer = Writer(kit);

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(free > 0
            ? InstanceWriteResult.Applied
            : new InstanceWriteResult(last && !reverse ? InstanceWriteOutcome.Unknown : InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));
        (await Raw(kit, first).KeyExistsAsync(Records(kit, first, logical).Effect.Data)).Should().Be(free == 0 && (reverse || !last), "only a refusal before the first effect leaves its side as it was");
        (await Raw(kit, second).StringGetAsync(Records(kit, second, logical).Effect.Data)).Should().Be(free > 0 ? "v1" : RedisValue.Null);
        (await Raw(kit, filled).SetLengthAsync(set)).Should().Be(MoveScripts.WitnessTokenLimit - free + (free > 0 ? 1 : 0));
        (await writer.WriteAsync(kit.Group, kit.LibraryPrefix + "beside-the-cap", OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    // A marked write that stops after its first effect leaves a marker for a cleanup, so it asks both sides before it starts.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_marked_write_whose_last_side_is_full_is_busy_and_leaves_no_marker(bool reverse, bool witnesses)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "marked-at-the-cap";
        var (first, last) = reverse ? (RecordSide.Src, RecordSide.Dst) : (RecordSide.Dst, RecordSide.Src);
        var (marked, other) = (Records(kit, first, logical), Records(kit, last, logical));
        await Raw(kit, last).StringSetAsync(other.Effect.Data, "v0");
        await FillAsync(Raw(kit, last), witnesses ? other.PeerWitnesses : other.Effect.Tokens);

        var result = await Writer(kit).WriteAsync(kit.Group, logical, NoOriginCache, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));
        (await Raw(kit, first).KeyExistsAsync([marked.Effect.Data, marked.Effect.Marker, marked.Effect.Tokens])).Should().Be(0);
        (await Raw(kit, last).StringGetAsync(other.Effect.Data)).Should().Be((RedisValue)"v0");
    }

    // A set that is full before the first effect refuses its witness, which was never there: no proof, and no broken contract.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_full_witness_set_on_the_second_side_leaves_the_write_unknown_and_the_group_open(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "witnesses-full";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        await FillAsync(kit.RawDst, n.PeerWitnesses);
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);
        using var full = new KeyMoveMeterRecorder(BusyInstrument, kit.Group);
        var writer = Writer(kit);

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var other = await writer.WriteAsync(kit.Group, kit.LibraryPrefix + "beside-the-full", OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(scripts ? InstanceWriteOutcome.Unknown : InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));
        other.Should().Be(InstanceWriteResult.Applied);
        broken.Measured.Should().BeEmpty();
        full.Measured.Should().ContainSingle().Which.Tags["side"].Should().Be("dst");
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Data)).Should().Be(!scripts);
    }

    [Theory]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    public async Task A_write_asks_the_second_side_first_when_only_one_side_runs_scripts(bool srcScripts, bool dstScripts, bool full)
    {
        await using var kit = await OpenAsync(srcScripts, dstScripts, reverse: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "scripts-on-one-side";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        if (full)
        {
            await FillAsync(kit.RawDst, n.PeerWitnesses);
        }
        else
        {
            await kit.RawDst.HashSetAsync(n.Effect.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1);
        }

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(full
            ? new InstanceWriteResult(InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity)
            : new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced));
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v0");
        (await TokensAsync(kit, logical)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_whose_second_server_is_known_to_be_down_is_not_sent_and_changes_nothing(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "second-down";
        var first = reverse ? RecordSide.Dst : RecordSide.Src;
        await Raw(kit, first).StringSetAsync(Records(kit, first, logical).Effect.Data, "v0");
        var sent = new ConcurrentQueue<string>();
        var down = Disconnected(Raw(kit, reverse ? RecordSide.Src : RecordSide.Dst));
        var up = ScriptsOn(Raw(kit, first), sent);
        var breaker = Breaker(kit, failures: 1);

        var result = await Writer(kit, src: reverse ? down : up, dst: reverse ? up : down, breaker: breaker).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, NoConnection));
        sent.Should().HaveCount(reverse ? RoomScripts : 0);
        (await Raw(kit, first).StringGetAsync(Records(kit, first, logical).Effect.Data)).Should().Be((RedisValue)"v0");
        breaker.State.Should().Be(reverse ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_write_whose_second_server_is_connected_and_silent_is_unknown_and_reads_a_miss()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "second-silent";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var silent = InterceptingProxy.Wrap(kit.RawDst, (method, _) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) ? Task.FromException<RedisResult>(Sent(NoReply)) : InterceptingProxy.Proceed);

        var result = await Writer(kit, dst: silent).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, NoReply));
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
    }

    // The first command of the effect that writes adds to a set, so a full memory refuses the script before the take, whose delete the server would still run.
    [Fact]
    public async Task A_write_that_a_full_memory_refuses_keeps_every_proven_token()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "full-memory";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");

        InstanceWriteResult result;
        await using (await FullMemoryAsync(TwoServerFixture.Src!))
        {
            result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        }

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        result.Reason.Should().Contain("OOM");
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v0");
        (await kit.RawSrc.SetMembersAsync(l.Proven)).Should().BeEquivalentTo(await kit.RawSrc.SetMembersAsync(l.Effect.Tokens)).And.HaveCount(MoveScripts.CompactAt);
        (await kit.RawDst.SetLengthAsync(n.Proven)).Should().Be(MoveScripts.CompactAt);
    }

    // A server does not undo what a script did before the command that fails, and the error carries no tokens to give back.
    [Fact]
    public async Task An_effect_that_fails_on_a_value_of_another_type_keeps_every_proven_token()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copied };
        var logical = kit.LibraryPrefix + "wrong-type";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var proven = Records(kit, RecordSide.Dst, logical).Proven;
        var due = await kit.RawDst.SetMembersAsync(proven);
        var merge = new InstanceHashEffect(InstanceHashOp.Merge, ["count", 1, "field", "value"]);

        var result = await Writer(kit).WriteHashAsync(kit.Group, logical, OriginBacked, state, merge, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        result.Reason.Should().Contain("WRONGTYPE");
        due.Should().HaveCount(MoveScripts.CompactAt);
        (await kit.RawDst.SetMembersAsync(proven)).Should().BeEquivalentTo(due);
    }

    // A failover can lose a token that a writer had taken and then gives back. The witness of it is what shows the loss.
    [Fact]
    public async Task A_proven_token_that_its_side_no_longer_holds_keeps_its_witness()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-and-given-back";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        RedisValue lost = $"{state.Id}/lost";
        await kit.RawSrc.SetAddAsync(l.PeerWitnesses, lost);
        await kit.RawDst.SetAddAsync(n.Proven, lost);

        (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "compacting", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);

        using var scope = new AssertionScope();
        (await kit.RawDst.SetLengthAsync(n.Effect.Tokens)).Should().Be(1);
        (await kit.RawSrc.SetContainsAsync(l.PeerWitnesses, lost)).Should().BeTrue();
        (await kit.RawDst.SetContainsAsync(n.Proven, lost)).Should().BeFalse("no later write takes it either");
    }

    // Nobody would retire or give back what such an effect took.
    [Fact]
    public async Task An_effect_outside_the_writer_leaves_the_due_proven_tokens()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "effect-without-take";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var proven = Records(kit, RecordSide.Src, logical).Proven;
        var due = await kit.RawSrc.SetMembersAsync(proven);

        (await Witness(kit).EffectAsync(kit.Group, logical, RecordSide.Src, CheckedMoveExpectation.Identity(state.Id), "v1", MoveScripts.NoExpiry, "outside", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);

        due.Should().HaveCount(MoveScripts.CompactAt);
        (await kit.RawSrc.SetMembersAsync(proven)).Should().BeEquivalentTo(due);
    }

    // Both sides are asked before a marked write. What is due stays in the proven sets until each effect takes it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_ask_of_a_marked_write_leaves_the_due_proven_tokens_to_its_effects(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "marked-take";
        await FillProvenAsync(Writer(kit), kit, state, logical, NoOriginCache);
        var marked = reverse ? RecordSide.Src : RecordSide.Dst;
        var due = new List<long>();
        var first = AtCall(Raw(kit, marked), 1, before: async () =>
        {
            due.Add(await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Proven));
            due.Add(await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Proven));
        });

        (await Writer(kit, src: reverse ? first : null, dst: reverse ? null : first).WriteAsync(kit.Group, logical, NoOriginCache, state, "v1", MoveScripts.NoExpiry, Ct))
            .Should().Be(InstanceWriteResult.Applied);

        using var scope = new AssertionScope();
        due.Should().Equal(MoveScripts.CompactAt, MoveScripts.CompactAt);
        (await TokensAsync(kit, logical)).Should().HaveCount(2, "each side keeps the token of the last write alone");
        await ShouldMirrorAsync(kit, logical);
    }

    [Theory]
    [InlineData(EvalRefusedReply, false, false)]
    [InlineData(EvalRefusedReply, true, false)]
    [InlineData(EvalRefusedReply, false, true)]
    [InlineData(EvalRefusedReply, true, true)]
    [InlineData(EvalUnknownReply, false, false)]
    [InlineData(EvalUnknownReply, true, false)]
    public async Task A_first_effect_the_server_refuses_to_start_is_not_sent_and_changes_nothing(string reply, bool reverse, bool delete)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var logical = kit.LibraryPrefix + "effect-refused";
        var result = await FailFirstSideAsync(kit, reverse, logical, 1, new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply), delete);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, reply));
        (await TokensAsync(kit, logical)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_first_effect_with_no_answer_or_another_error_leaves_the_write_unknown(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var logical = kit.LibraryPrefix + "effect-unanswered";
        Exception[] failures =
        [
            Sent(NoReply),
            new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent),
            new RedisServerException(RedisErrorKind.None, CommandFlags.None, OtherReply),
        ];

        using var scope = new AssertionScope();
        foreach (var failure in failures)
        {
            (await FailFirstSideAsync(kit, reverse, logical, 1, failure)).Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, failure.Message));
        }
    }

    // The check of the first token comes after its effect, on the same server.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_check_the_server_refuses_to_start_after_the_first_effect_leaves_the_write_unknown(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var logical = kit.LibraryPrefix + "check-refused";
        var result = await FailFirstSideAsync(kit, reverse, logical, 2, new RedisServerException(RedisErrorKind.None, CommandFlags.None, EvalRefusedReply));

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, EvalRefusedReply));
        (await TokensAsync(kit, logical)).Should().ContainSingle();
    }

    private static async Task<InstanceWriteResult> FailFirstSideAsync(TwoServerKit kit, bool reverse, string logical, int call, Exception failure, bool delete = false)
    {
        var state = (await kit.ReadStateAsync())!;
        var first = FailAtCall(Raw(kit, reverse ? RecordSide.Dst : RecordSide.Src), call, () => failure);
        return await Writer(kit, src: reverse ? null : first, dst: reverse ? first : null)
            .WriteAsync(kit.Group, logical, OriginBacked, state, delete ? RedisValue.Null : "v1", MoveScripts.NoExpiry, Ct);
    }

    private static async Task<RedisValue[]> TokensAsync(TwoServerKit kit, string logical) =>
    [
        .. await kit.RawSrc.SetMembersAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens),
        .. await kit.RawDst.SetMembersAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens),
    ];

    // Every script a database sends, the room read included.
    private static IDatabase ScriptsOn(IDatabase database, ConcurrentQueue<string> sent) => InterceptingProxy.Wrap(database, (method, args) =>
    {
        if (method.Name == nameof(IDatabase.ScriptEvaluateAsync))
        {
            sent.Enqueue((string)args[0]!);
        }

        return InterceptingProxy.Proceed;
    });

    // A database whose connection is down and known to be: no command is sent.
    private static IDatabase Disconnected(IDatabase database) => InterceptingProxy.Wrap(database, (method, _) => method.Name switch
    {
        nameof(IDatabase.IsConnected) => false,
        nameof(IDatabase.ScriptEvaluateAsync) => Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, NoConnection)),
        _ => InterceptingProxy.Proceed,
    });

    // The server refuses every command that would add to its memory until the result is disposed.
    private static async Task<IAsyncDisposable> FullMemoryAsync(string endpoint)
    {
        var connection = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        var server = connection.GetServers()[0];
        var limit = (await server.ConfigGetAsync("maxmemory"))[0].Value;
        var policy = (await server.ConfigGetAsync("maxmemory-policy"))[0].Value;
        await server.ConfigSetAsync("maxmemory-policy", "noeviction");
        await server.ConfigSetAsync("maxmemory", "1");
        return new FullMemory(connection, server, limit, policy);
    }

    private sealed class FullMemory(ConnectionMultiplexer connection, IServer server, string limit, string policy) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await server.ConfigSetAsync("maxmemory", limit);
            await server.ConfigSetAsync("maxmemory-policy", policy);
            await connection.DisposeAsync();
        }
    }
}
