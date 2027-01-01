using System.Threading.Channels;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The writer's default outcome, its breaker blame, its telemetry and its hold on a move that lost a witness or token; a promotion whose replica wait is cancelled.
public sealed partial class InstancePromotionTests
{
    private const string BusyInstrument = KeyMoveTelemetry.WitnessBusyInstrument;
    private const string BrokenInstrument = KeyMoveTelemetry.ContractBrokenInstrument;
    private const string NoReply = "Timeout awaiting the reply.";
    private const int EveryCall = 0;
    private const string NewMoveId = "another-move";
    private const string ReadOnlyReply = "READONLY You can't write against a read only replica.";
    private const string OutOfMemoryReply = "OOM command not allowed when used memory > 'maxmemory'.";
    private const string BusyReply = "BUSY Redis is busy running a script.";
    private const string LoadingReply = "LOADING Redis is loading the dataset in memory";
    private const string MasterDownReply = "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.";
    private const string NoScriptReply = "NOSCRIPT No matching script. Please use EVAL.";
    private const string ClusterDownReply = "CLUSTERDOWN The cluster is down";
    private const string OtherReply = "ERR something else";
    private const string ExecAbortReply = "EXECABORT Transaction discarded because of previous errors.";
    private const string WrongTypeReply = "WRONGTYPE Operation against a key holding the wrong kind of value";
    private const int WriterFirstWitnessCall = 1;

    // A write is Src calls: 1 the source delete, 2 its CHK, 3 the WIT of the second step; Dst calls: 1 the WIT of the first step, 2 BUMP, 3 its CHK.
    public static TheoryData<bool, string, bool, int, bool> ServerErrors()
    {
        (string Reply, bool Counted)[] replies =
        [
            (ReadOnlyReply, true), (OutOfMemoryReply, true), (BusyReply, true), (LoadingReply, true), (MasterDownReply, true),
            (NoScriptReply, true), (ClusterDownReply, true), (OtherReply, false),
        ];
        (bool SilentSource, int Call)[] everywhere = [(true, 1), (true, 2), (true, 3), (false, 1), (false, 2), (false, 3)];
        var data = new TheoryData<bool, string, bool, int, bool>();
        foreach (var scripts in new[] { true, false })
        {
            foreach (var (reply, counted) in replies)
            {
                var places = reply is ReadOnlyReply or LoadingReply or OtherReply ? everywhere : everywhere[..2];
                foreach (var (silentSource, call) in places)
                {
                    data.Add(scripts, reply, silentSource, call, counted && silentSource);
                }
            }
        }

        return data;
    }

    // The same places as above. A queued command the server refuses at queue time fails EXEC with EXECABORT; only the first step's effect applies nothing for certain.
    public static TheoryData<string, bool, int, bool, bool> QueueRefusals()
    {
        (string Reply, bool Counted)[] replies =
        [
            (ReadOnlyReply, true), (OutOfMemoryReply, true), (BusyReply, true), (LoadingReply, true), (MasterDownReply, true),
            (NoScriptReply, true), (ClusterDownReply, true), (OtherReply, false),
        ];
        var data = new TheoryData<string, bool, int, bool, bool>();
        foreach (var (reply, counted) in replies)
        {
            foreach (var silentSource in new[] { true, false })
            {
                foreach (var call in new[] { 1, 2, 3 })
                {
                    var firstEffect = silentSource && call == 1;
                    data.Add(reply, silentSource, call, counted && silentSource, firstEffect);
                }
            }
        }

        return data;
    }

    [Fact]
    public void A_default_write_result_is_not_a_success()
    {
        default(InstanceWriteResult).Outcome.Should().NotBe(InstanceWriteOutcome.Applied);
        InstanceWriteResult.Applied.Outcome.Should().NotBe(InstanceWriteOutcome.Unknown);
    }

    [Theory]
    [MemberData(nameof(ServerErrors))]
    public async Task A_server_that_cannot_serve_ends_a_write_unknown_and_does_not_close_the_group(bool scripts, string reply, bool silentSource, int call, bool blamesSource)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "cannot-serve";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var cut = FailAtCall(silentSource ? kit.RawSrc : kit.RawDst, call, () => new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply));
        var writer = silentSource ? Writer(kit, src: cut, breaker: breaker) : Writer(kit, dst: cut, breaker: breaker);
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var first = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, reply));
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
        second.Outcome.Should().NotBe(InstanceWriteOutcome.Closed);
        second.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
        broken.Measured.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(QueueRefusals))]
    public async Task A_transaction_the_server_discards_for_a_refusal_to_serve_is_blamed_on_that_side(
        string reply, bool silentSource, int call, bool blamesSource, bool nothingApplied)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "queue-refused";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var cut = DiscardAtCall(silentSource ? kit.RawSrc : kit.RawDst, call, reply == OtherReply ? null : new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply));
        var writer = silentSource ? Writer(kit, src: cut, breaker: breaker) : Writer(kit, dst: cut, breaker: breaker);
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var first = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(nothingApplied ? InstanceWriteOutcome.NotSent : InstanceWriteOutcome.Unknown, ExecAbortReply));
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
        second.Outcome.Should().NotBe(InstanceWriteOutcome.Closed);
        second.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
        broken.Measured.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_command_map_without_the_probe_command_leaves_a_discarded_transaction_unblamed(bool unmark)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "probe-unmapped";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var unmapped = new RedisCommandException("This operation has been disabled in the command-map and cannot be used: SETRANGE");
        var writer = unmark
            ? Writer(kit, dst: DiscardAtCall(kit.RawDst, WriterUnmarkCall, unmapped), breaker: breaker)
            : Writer(kit, src: DiscardAtCall(kit.RawSrc, 1, unmapped), breaker: breaker);

        var first = await writer.WriteAsync(kit.Group, logical, unmark ? NoOriginCache : OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(unmark ? InstanceWriteOutcome.Unknown : InstanceWriteOutcome.NotSent, ExecAbortReply));
        breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    // A marked write has no reverse program on this branch, so its unmark runs on the destination only.
    [Theory]
    [InlineData(ReadOnlyReply, ReadOnlyReply)]
    [InlineData(OutOfMemoryReply, null)]
    [InlineData(OtherReply, ExecAbortReply)]
    public async Task An_unmark_the_server_discards_names_what_the_primary_refuses_with_and_blames_no_source(string reply, string? reason)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "unmark-refused";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var cut = DiscardAtCall(kit.RawDst, WriterUnmarkCall, reply == OtherReply ? null : new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply));
        var writer = Writer(kit, dst: cut, breaker: breaker);
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var first = await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, reason ?? (BelowQueuedDelete(kit.RawDst, kit.DstCapabilities.Version) ? OutOfMemoryReply : ExecAbortReply)));
        breaker.State.Should().Be(SourceBreakerState.Closed);
        second.Outcome.Should().NotBe(InstanceWriteOutcome.Closed);
        second.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
        broken.Measured.Should().BeEmpty();
    }

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OutOfMemoryReply, true)]
    [InlineData(WrongTypeReply, false)]
    public async Task A_queued_command_that_fails_after_a_committed_exec_blames_only_a_source_that_cannot_serve(string reply, bool blamesSource)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "queued-fails";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: FailQueuedAtCall(kit.RawSrc, 1, new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply)), breaker: breaker);

        var first = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, reply));
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
        second.Outcome.Should().NotBe(InstanceWriteOutcome.Closed);
    }

    [Theory]
    [InlineData(true, false, 1, false)]
    [InlineData(false, false, 1, false)]
    [InlineData(true, true, 2, true)]
    [InlineData(false, true, 2, true)]
    [InlineData(true, true, 3, true)]
    [InlineData(false, true, 3, true)]
    [InlineData(true, false, 3, false)]
    [InlineData(false, false, 3, false)]
    public async Task An_unanswered_witness_or_check_blames_the_side_that_took_the_command(bool scripts, bool silentSource, int call, bool blamesSource)
    {
        // Forward write. Src calls: 1 the source delete, 2 its CHK, 3 the WIT of the second step. Dst calls: 1 the WIT of the first step, 2 BUMP, 3 its CHK.
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "unanswered-proof";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var cut = NoReplyAtCall(silentSource ? kit.RawSrc : kit.RawDst, call);
        var writer = silentSource ? Writer(kit, src: cut, breaker: breaker) : Writer(kit, dst: cut, breaker: breaker);

        var first = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, NoReply));
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
        second.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
    }

    // With scripts the first effect refuses the write, so the other side is not asked.
    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    public async Task A_write_at_the_token_cap_counts_each_full_side_it_asks(bool scripts, bool sourceFull, bool destinationFull)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "cap-counted";
        var filled = Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"{state.Id}/filler-{i}").ToArray();
        if (sourceFull)
        {
            await kit.RawSrc.SetAddAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens, filled);
        }

        if (destinationFull)
        {
            await kit.RawDst.SetAddAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens, filled);
        }

        using var busy = new KeyMoveMeterRecorder(BusyInstrument, kit.Group);
        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Busy);
        busy.Measured.Select(m => m.Tags["side"]).Should().BeEquivalentTo(
            new[] { sourceFull ? "src" : null, destinationFull && !scripts ? "dst" : null }.Where(side => side is not null));
        busy.Measured.Should().OnlyContain(m => m.Tags["reason"] == CheckedMoveResult.TokenCapacity);
    }

    // A stage change between two commands of a write: before the witness of its first step, and before its second step.
    [Theory]
    [InlineData(true, WriterFirstWitnessCall)]
    [InlineData(false, WriterFirstWitnessCall)]
    [InlineData(true, WriterBumpCall)]
    [InlineData(false, WriterBumpCall)]
    public async Task A_write_that_meets_a_newer_identity_after_its_first_effect_is_unknown_and_leaves_the_group_open(bool scripts, int call)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "newer-identity";
        var control = Records(kit, RecordSide.Dst, logical).Effect.Control;
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var cut = Writer(kit, dst: AtCall(kit.RawDst, call, before: () => kit.RawDst.HashSetAsync(control, StateFields.Id, "newer")));
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var result = await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.IdentityChanged));
        broken.Measured.Should().BeEmpty();
        await kit.RawDst.HashSetAsync(control, StateFields.Id, state.Id);
        (await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_witness_set_that_fills_up_before_the_witness_of_a_write_leaves_the_group_open(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "filled-between";
        var writer = Writer(kit, dst: AtCall(kit.RawDst, WriterFirstWitnessCall, before: () => FillAsync(kit.RawDst, Records(kit, RecordSide.Dst, logical).PeerWitnesses)));
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var full = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var other = await writer.WriteAsync(kit.Group, kit.LibraryPrefix + "beside-the-filled", OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        full.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, CheckedMoveResult.TokenCapacity));
        other.Should().Be(InstanceWriteResult.Applied);
        broken.Measured.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_that_loses_its_token_closes_the_group_for_that_move_only(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "contract-lost";
        var l = Records(kit, RecordSide.Src, logical).Effect;
        await kit.RawSrc.StringSetAsync(l.Data, "v0");
        var cut = Writer(kit, src: AtCall(kit.RawSrc, WriterSourceCheckCall, before: () => kit.RawSrc.KeyDeleteAsync(l.Tokens)));
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        var first = await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);
        var newMove = await cut.WriteAsync(kit.Group, logical, OriginBacked, state with { Id = NewMoveId }, "v3", MoveScripts.NoExpiry, Ct);
        var sameMove = await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v4", MoveScripts.NoExpiry, Ct);
        var other = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v5", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        second.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ContractBroken));
        newMove.Outcome.Should().NotBe(InstanceWriteOutcome.Closed);
        newMove.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
        sameMove.Should().Be(second);
        other.Reason.Should().NotBe(InstanceWriteResult.ContractBroken);
        broken.Measured.Should().ContainSingle().Which.Tags["side"].Should().Be("src");
    }

    [Theory(Timeout = 30000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_broken_contract_is_told_once_per_group_and_move_without_a_key(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var alerts = Channel.CreateUnbounded<KeyMoveAlert>();
        InstanceWriter? opened = null;
        var writing = string.Empty;

        // A source call that finds the token of the write is its check. The second write runs inside the first, so both passed the check for a broken group.
        var src = AtCall(kit.RawSrc, EveryCall, before: async () =>
        {
            if (await kit.RawSrc.KeyDeleteAsync(Records(kit, RecordSide.Src, kit.LibraryPrefix + writing).Effect.Tokens) && writing == "contract-a")
            {
                await LoseAsync("contract-b", state.Id);
            }
        });
        opened = Writer(kit, src: src, alert: alert => alerts.Writer.TryWrite(alert));
        using var broken = new KeyMoveMeterRecorder(BrokenInstrument, kit.Group);

        await LoseAsync("contract-a", state.Id);
        var first = await alerts.Reader.ReadAsync(Ct);
        await LoseAsync("contract-c", NewMoveId);
        var second = await alerts.Reader.ReadAsync(TestContext.Current.CancellationToken);
        await LoseAsync("contract-d", state.Id);

        using var scope = new AssertionScope();
        foreach (var alert in new[] { first, second })
        {
            alert.Group.Should().Be(kit.Group);
            alert.Code.Should().Be("move_contract_broken");
            alert.Detail.Should().StartWith("contract_broken:Src:").And.NotContain("contract-").And.NotContain(kit.LibraryPrefix);
        }

        alerts.Reader.TryRead(out _).Should().BeFalse("each move of the group is told once");
        broken.Measured.Should().HaveCount(4, "the counter counts every write");

        async Task LoseAsync(string name, string id)
        {
            writing = name;
            var logical = kit.LibraryPrefix + name;
            await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
            await kit.RawSrc.HashSetAsync(Records(kit, RecordSide.Src, logical).Effect.Control, StateFields.Id, id);
            await kit.RawDst.HashSetAsync(Records(kit, RecordSide.Dst, logical).Effect.Control, StateFields.Id, id);
            await opened!.WriteAsync(kit.Group, logical, OriginBacked, state with { Id = id }, "v1", MoveScripts.NoExpiry, Ct);
        }
    }

    [Theory(Timeout = 30000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_alert_handler_that_blocks_or_throws_does_not_hold_or_fail_the_write(bool throws)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "contract-handler";
        var l = Records(kit, RecordSide.Src, logical).Effect;
        await kit.RawSrc.StringSetAsync(l.Data, "v0");
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cut = Writer(kit, src: AtCall(kit.RawSrc, WriterSourceCheckCall, before: () => kit.RawSrc.KeyDeleteAsync(l.Tokens)), alert: _ =>
        {
            entered.TrySetResult();
            if (throws)
            {
                throw new InvalidOperationException("the handler of the application failed");
            }

#pragma warning disable xUnit1031 // The handler blocks its thread on purpose, as code of an application can.
            ended.Task.Wait(Ct);
#pragma warning restore xUnit1031
        });

        var result = await cut.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        await entered.Task.WaitAsync(TestContext.Current.CancellationToken);
        ended.SetResult();

        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_ignores_its_lifetime_and_a_missing_group_is_refused(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "delete-life";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");

        var deleted = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, RedisValue.Null, 0, Ct);
        var empty = () => Writer(kit).WriteAsync(string.Empty, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var missing = () => Writer(kit).WriteAsync(null!, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        deleted.Should().Be(InstanceWriteResult.Applied);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        await empty.Should().ThrowAsync<ArgumentException>();
        await missing.Should().ThrowAsync<ArgumentNullException>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_caller_cancellation_in_the_replica_wait_of_the_publish_is_unknown_and_not_a_throw(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "publish-cancelled";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        using var caller = new CancellationTokenSource();
        var options = Options(kit) with
        {
            ReplicaWait = (_, _, token) =>
            {
                caller.Cancel();
                token.ThrowIfCancellationRequested();
                return Task.CompletedTask;
            },
        };

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, state, options, caller.Token);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.Unknown);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeTrue();
    }

    private static RedisTimeoutException Sent(string message) => new(CommandFlags.None, message, CommandStatus.Sent);

    // The n-th script or transaction this database sends is taken and never answered.
    private static Task<long> FillAsync(IDatabase database, RedisKey witnesses) =>
        database.SetAddAsync(witnesses, [.. Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"held-{i}")]);

    private static IDatabase NoReplyAtCall(IDatabase database, int call) => FailAtCall(database, call, () => Sent(NoReply));

    // The n-th transaction of this database fails its EXEC as the client does when the server refused a queued command: EXECABORT, with no word of the cause
    // (the queued tasks fail with the same text, RedisTransaction.TransactionProcessor in StackExchange.Redis 3.5.0). The write of nothing sent alone afterwards, as the writer sends it, gets the refusal.
    // A lone HDEL is served under a full memory on every version and SETRANGE is not, so an out of memory refusal reaches the second only.
    private static IDatabase DiscardAtCall(IDatabase database, int call, Exception? refusal)
    {
        var calls = 0;
        var discarded = false;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (discarded && refusal is not null && method.Name == nameof(IDatabase.StringSetRangeAsync))
            {
                return Task.FromException<RedisValue>(refusal);
            }

            if (discarded && refusal is not null && method.Name == nameof(IDatabase.HashDeleteAsync) && !refusal.Message.StartsWith("OOM", StringComparison.Ordinal))
            {
                return Task.FromException<bool>(refusal);
            }

            if (method.Name != nameof(IDatabase.CreateTransaction) || Interlocked.Increment(ref calls) != call)
            {
                return InterceptingProxy.Proceed;
            }

            return InterceptingProxy.Wrap(database.CreateTransaction(args.Length > 0 ? args[0] : null), (inner, _) =>
            {
                if (inner.Name != nameof(ITransaction.ExecuteAsync))
                {
                    return InterceptingProxy.Proceed;
                }

                discarded = true;
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.ExecAbort, CommandFlags.None, ExecAbortReply));
            });
        });
    }

    // The n-th transaction of this database commits, and its token add fails at run time.
    private static IDatabase FailQueuedAtCall(IDatabase database, int call, Exception failure)
    {
        var calls = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name != nameof(IDatabase.CreateTransaction) || Interlocked.Increment(ref calls) != call)
            {
                return InterceptingProxy.Proceed;
            }

            return InterceptingProxy.Wrap(database.CreateTransaction(args.Length > 0 ? args[0] : null), (inner, queued) =>
                inner.Name == nameof(ITransaction.SetAddAsync) && queued is [RedisKey, RedisValue, CommandFlags] ? Task.FromException<bool>(failure) : InterceptingProxy.Proceed);
        });
    }

    // The n-th script or transaction this database sends fails with the exception.
    private static IDatabase FailAtCall(IDatabase database, int call, Func<Exception> failure)
    {
        var calls = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            var script = method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string text, RedisKey[], RedisValue[], CommandFlags] && !text.Contains(RoomStep, StringComparison.Ordinal);
            if ((!script && method.Name != nameof(IDatabase.CreateTransaction)) || Interlocked.Increment(ref calls) != call)
            {
                return InterceptingProxy.Proceed;
            }

            if (script)
            {
                return Task.FromException<RedisResult>(failure());
            }

            return InterceptingProxy.Wrap(database.CreateTransaction(args.Length > 0 ? args[0] : null), (inner, _) =>
                inner.Name == nameof(ITransaction.ExecuteAsync) ? Task.FromException<bool>(failure()) : InterceptingProxy.Proceed);
        });
    }
}
