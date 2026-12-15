using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Compaction beside other writers, reads, promotions and repairs. The retire is two steps, so a sampler that holds an older sample must never report a retired token as a rollback.
public sealed partial class InstancePromotionTests
{
    private const string SampleStep = "local checkpoints = {";
    private const string RetireStep = "local marker = KEYS[5] and redis.call('GET', KEYS[5])";

    // Source calls of a compacting origin-backed write on the script path: 1 the source delete, 2 its CHK, 3 WIT of the destination token, 4 the retire of the
    // destination's witnesses, 5 the retire of the source tokens. Without scripts the room read opens a transaction of its own, which moves each call by one.
    private const int CompactingSourceRetireCall = 5;
    private const int CompactingSourceEffectCall = 1;

    // Source calls of a promotion: 1 SNAP, 2 the re-read of a source the target witnesses more of.
    private const int PromotionSourceReread = 2;

    [Fact]
    public async Task A_room_read_on_the_script_path_is_a_single_command_per_side()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "one-trip";
        var sent = new List<string>();
        var src = Recording(kit.RawSrc, sent);
        var dst = Recording(kit.RawDst, sent);

        var room = await Task.WhenAll(Witness(kit, src, dst).WitnessRoomAsync(kit.Group, logical, RecordSide.Src, state.Id), Witness(kit, src, dst).WitnessRoomAsync(kit.Group, logical, RecordSide.Dst, state.Id));

        room.Should().OnlyContain(side => side.HasRoom);
        sent.Should().Equal(nameof(IDatabase.ScriptEvaluateAsync), nameof(IDatabase.ScriptEvaluateAsync));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_proven_tokens_leave_their_set_with_the_first_room_read_that_finds_them_due(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "taken-once";
        var witness = Witness(kit);
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);

        var first = await witness.WitnessRoomAsync(kit.Group, logical, RecordSide.Src, state.Id);
        var second = await witness.WitnessRoomAsync(kit.Group, logical, RecordSide.Src, state.Id);

        using var scope = new AssertionScope();
        first.HasRoom.Should().BeTrue();
        first.Proven.Should().HaveCount(MoveScripts.CompactAt);
        second.HasRoom.Should().BeTrue();
        second.Proven.Should().BeEmpty();
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Proven)).Should().BeFalse();
        (await witness.WitnessRoomAsync(kit.Group, logical, RecordSide.Dst, state.Id)).Proven.Should().HaveCount(MoveScripts.CompactAt);
    }

    [Fact]
    public async Task Two_writers_that_start_together_retire_the_proven_tokens_once()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "two-writers";
        var retired = new List<int>();
        var reported = new List<RecordSide>();
        var (src, dst) = (RetireCounting(kit.RawSrc, retired), RetireCounting(kit.RawDst, retired));
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);

        // The second writer runs whole right after the first one has taken its tokens and before its first step.
        var first = AtCall(src, CompactingSourceEffectCall, before: async () =>
            (await Writer(kit, src, dst, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "second", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied));
        var result = await Writer(kit, first, dst, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "first", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        reported.Should().BeEmpty();
        retired.Count(size => size > MoveScripts.CompactAt).Should().Be(4, "the tokens of each side leave its peer's witnesses and then its own set, once");
        await ShouldMirrorAsync(kit, logical);
    }

    [Fact]
    public async Task A_writer_that_runs_whole_between_the_two_retire_steps_leaves_a_mirrored_key_and_no_report()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "between-steps";
        var retired = new List<int>();
        var reported = new List<RecordSide>();
        var (src, dst) = (RetireCounting(kit.RawSrc, retired), RetireCounting(kit.RawDst, retired));
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var between = AtCall(src, CompactingSourceRetireCall, before: async () =>
            (await Writer(kit, src, dst, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "second", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied));

        var result = await Writer(kit, between, dst, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "first", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        reported.Should().BeEmpty();
        retired.Count(size => size > MoveScripts.CompactAt).Should().Be(4);
        await ShouldMirrorAsync(kit, logical);
        (await Witness(kit, report: (_, _, side) => reported.Add(side)).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"second");
        reported.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stop_between_the_two_retire_steps_is_finished_by_the_next_writer_and_reads_stay_clean(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "stopped";
        var reported = new List<RecordSide>();
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var stop = AtCall(kit.RawSrc, Past(scripts, CompactingSourceRetireCall), before: () => throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "stopped"));

        var stopped = await Writer(kit, src: stop).WriteAsync(kit.Group, logical, OriginBacked, state, "first", MoveScripts.NoExpiry, Ct);
        var reading = await Witness(kit, report: (_, _, side) => reported.Add(side)).ReadAsync(kit.Group, logical, state, Ct);
        var next = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "second", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        stopped.Should().Be(InstanceWriteResult.Applied);
        reading.Should().Be((RedisValue)"first");
        next.Should().Be(InstanceWriteResult.Applied);
        reported.Should().BeEmpty();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            (await Raw(kit, side).SetLengthAsync(Records(kit, side, logical).Effect.Tokens)).Should().BeLessThan(MoveScripts.CompactAt);
        }

        await ShouldMirrorAsync(kit, logical);
        (await Witness(kit, report: (_, _, side) => reported.Add(side)).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"second");
        reported.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_forward_read_that_samples_one_side_across_a_retire_reports_no_rollback(bool lateSource)
    {
        var late = lateSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "read-across";
        var reported = new List<RecordSide>();
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        await DeleteDigestsAsync(kit, logical);
        var (early, delayed) = StraddlingSamples(kit, late, () => Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "compacting", MoveScripts.NoExpiry, Ct));

        var read = await Witness(kit, src: late == RecordSide.Src ? delayed : early, dst: late == RecordSide.Src ? early : delayed, report: (_, _, side) => reported.Add(side))
            .ReadAsync(kit.Group, logical, state, Ct);

        using var scope = new AssertionScope();
        reported.Should().BeEmpty();
        read.Should().Be((RedisValue)"compacting");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_forward_read_whose_peer_is_sampled_before_a_retire_and_side_after_it_reads_the_value(bool lateSource)
    {
        var late = lateSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "read-retired";
        var reported = new List<RecordSide>();
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        await DeleteDigestsAsync(kit, logical);
        var (early, delayed) = StraddlingSamples(kit, late, () => RetireProvenAsync(kit, logical, state.Id));

        var read = await Witness(kit, src: late == RecordSide.Src ? delayed : early, dst: late == RecordSide.Src ? early : delayed, report: (_, _, side) => reported.Add(side))
            .ReadAsync(kit.Group, logical, state, Ct);

        using var scope = new AssertionScope();
        reported.Should().BeEmpty();
        read.Should().Be((RedisValue)$"v{MoveScripts.CompactAt - 1}");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_promotion_whose_source_write_after_the_snapshot_is_retired_before_the_source_re_read_reports_no_rollback(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "promote-source-retired";
        var reported = new List<RecordSide>();
        await kit.RawSrc.StringSetAsync(L(kit, logical), "source");
        var written = AfterFirstCall(kit.RawSrc, async () => (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "later", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied));
        var cut = AtCall(written, PromotionSourceReread, before: () => RetireProvenAsync(kit, logical, state.Id));

        var outcome = await Witness(kit, src: cut, report: (_, _, side) => reported.Add(side)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        reported.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_promotion_whose_snapshot_precedes_a_retire_ends_unpublished_and_reports_no_rollback(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "promote-across";
        var reported = new List<RecordSide>();
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "source");
        var cut = AfterFirstCall(kit.RawSrc, () => RetireProvenAsync(kit, logical, state.Id));

        var outcome = await Witness(kit, src: cut, report: (_, _, side) => reported.Add(side)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        reported.Should().BeEmpty();
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"source");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_repair_check_that_samples_one_side_across_a_retire_starts_no_repair(bool lateSource)
    {
        var late = lateSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "repair-across";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var (early, delayed) = StraddlingSamples(kit, late, () => Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "compacting", MoveScripts.NoExpiry, Ct));
        var witness = Witness(kit, src: late == RecordSide.Src ? delayed : early, dst: late == RecordSide.Src ? early : delayed);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);

        var result = await witness.RepairAsync(kit.Group, logical, late, state, kit.Sequence, options, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Id.Should().Be(state.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_whose_set_stopped_before_its_clear_stays_a_destination_token_through_a_compacting_delete(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "marker-kept";
        var n = Records(kit, RecordSide.Dst, logical);
        var writer = Writer(kit);
        for (var write = 0; write < MoveScripts.CompactAt - 1; write++)
        {
            (await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, $"v{write}", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        }

        var stop = AtCall(kit.RawDst, WriterUnmarkCall, before: () => throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "stopped"));
        (await Writer(kit, dst: stop).WriteAsync(kit.Group, logical, NoOriginCache, state, "marked", MoveScripts.NoExpiry, Ct)).Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        var marker = await kit.RawDst.StringGetAsync(n.Effect.Marker);

        var deleted = await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, RedisValue.Null, MoveScripts.NoExpiry, Ct);
        var cleaned = await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, marker.ToString(), null, Ct);

        using var scope = new AssertionScope();
        marker.IsNull.Should().BeFalse();
        deleted.Should().Be(InstanceWriteResult.Applied);
        (await kit.RawDst.SetLengthAsync(n.Effect.Tokens)).Should().BeLessThan(MoveScripts.CompactAt, "the delete compacted the destination");
        (await kit.RawDst.SetContainsAsync(n.Proven, marker)).Should().BeTrue("a later retire takes the marker once it is cleared");
        cleaned.Should().Be(InstancePromotionOutcome.MarkerCleaned);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_of_the_source_refuses_when_a_retire_and_a_landed_write_keep_the_token_count(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "same-count";
        var l = Records(kit, RecordSide.Src, logical);
        var witness = Witness(kit);
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v1");
        (await witness.EffectAsync(kit.Group, logical, RecordSide.Src, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v1", RedisValue.Null), "v1", MoveScripts.NoExpiry, "first", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var retiring = await kit.RawSrc.SetMembersAsync(l.Effect.Tokens);
        retiring.Should().HaveCount(1);

        // Source calls of the promotion: 1 SNAP, 2 WIT of the target token, 3 the delete.
        var cut = AtCall(kit.RawSrc, 3, before: async () =>
        {
            (await witness.EffectAsync(kit.Group, logical, RecordSide.Src, new CheckedMoveExpectation(state.Id, RedisValue.Null, "v1", RedisValue.Null), "v1", MoveScripts.NoExpiry, "second", Ct))
                .Outcome.Should().Be(CheckedMoveOutcome.Applied);
            (await witness.RetirePeerWitnessesAsync(kit.Group, logical, RecordSide.Src, state.Id, retiring, Ct)).Should().BeTrue();
            (await witness.RetireTokensAsync(kit.Group, logical, RecordSide.Src, state.Id, retiring, Ct)).Should().BeTrue();
        });

        var outcome = await Witness(kit, src: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        (await kit.RawSrc.SetLengthAsync(l.Effect.Tokens)).Should().Be(1);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_that_does_not_apply_gives_the_proven_tokens_it_took_back(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "given-back";
        await FillProvenAsync(Writer(kit), kit, state, logical, OriginBacked);
        var unsent = AtCall(kit.RawSrc, Past(scripts, CompactingSourceEffectCall), before: () => throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation."));

        var result = await Writer(kit, src: unsent).WriteAsync(kit.Group, logical, OriginBacked, state, "refused", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.NotSent);
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var records = Records(kit, side, logical);
            (await Raw(kit, side).SetLengthAsync(records.Proven)).Should().Be(MoveScripts.CompactAt);
            (await Raw(kit, side).SetLengthAsync(records.Effect.Tokens)).Should().Be(MoveScripts.CompactAt);
        }
    }

    [Fact]
    public async Task A_watched_check_adds_its_token_to_the_proven_set_inside_its_own_transaction()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "watched-proof";
        var l = Records(kit, RecordSide.Src, logical);
        var plain = new List<RedisKey>();
        var src = InterceptingProxy.Wrap(kit.RawSrc, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.SetAddAsync) && args is [RedisKey key, ..] && key == l.Proven)
            {
                plain.Add(key);
            }

            return InterceptingProxy.Proceed;
        });

        (await Writer(kit, src: src).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);

        using var scope = new AssertionScope();
        plain.Should().BeEmpty("the proof joins the set in the transaction that checks the token and the identity");
        (await kit.RawSrc.SetMembersAsync(l.Proven)).Should().BeEquivalentTo(await kit.RawSrc.SetMembersAsync(l.Effect.Tokens));
    }

    [Fact]
    public async Task A_watched_check_whose_transaction_aborts_is_classified_by_a_read_and_adds_no_proof()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "aborted-proof";
        var l = Records(kit, RecordSide.Src, logical);

        // Source transactions of a forward origin-backed write: 1 the source delete, 2 its check, which aborts once with its own conditions met.
        var aborting = AbortingOnce(kit.RawSrc, 2, l.Effect.Data, () => { });

        (await Writer(kit, src: aborting).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);

        (await kit.RawSrc.SetLengthAsync(l.Effect.Tokens)).Should().Be(1);
        (await kit.RawSrc.KeyExistsAsync(l.Proven)).Should().BeFalse();
    }

    private static int Past(bool scripts, int call) => scripts ? call : call + 1;

    private static async Task FillProvenAsync(InstanceWriter writer, TwoServerKit kit, StateRecord state, string logical, InstanceMoveCacheRequirements cache)
    {
        for (var write = 0; write < MoveScripts.CompactAt; write++)
        {
            (await writer.WriteAsync(kit.Group, logical, cache, state, $"v{write}", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        }
    }

    // The proven tokens of both sides retired as a writer does it: the peers' witnesses first, then the tokens.
    private static async Task RetireProvenAsync(TwoServerKit kit, string logical, string id)
    {
        var witness = Witness(kit);
        var proven = new List<(RecordSide Side, RedisValue[] Tokens)>();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            proven.Add((side, await Raw(kit, side).SetMembersAsync(Records(kit, side, logical).Proven)));
        }

        foreach (var (side, tokens) in proven)
        {
            (await witness.RetirePeerWitnessesAsync(kit.Group, logical, side, id, tokens, Ct)).Should().BeTrue();
        }

        foreach (var (side, tokens) in proven)
        {
            (await witness.RetireTokensAsync(kit.Group, logical, side, id, tokens, Ct)).Should().BeTrue();
        }
    }

    // Reads sample both sides in full; without digests the first pair is a full one. The early side answers first, then the whole write runs, then the late side answers.
    private static (IDatabase Early, IDatabase Delayed) StraddlingSamples(TwoServerKit kit, RecordSide late, Func<Task<InstanceWriteResult>> compacting) =>
        StraddlingSamples(kit, late, async () => (await compacting()).Should().Be(InstanceWriteResult.Applied));

    private static (IDatabase Early, IDatabase Delayed) StraddlingSamples(TwoServerKit kit, RecordSide late, Func<Task> between)
    {
        var sampled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var early = AtFullSample(Raw(kit, late == RecordSide.Src ? RecordSide.Dst : RecordSide.Src), after: () =>
        {
            sampled.TrySetResult();
            return Task.CompletedTask;
        });
        var delayed = AtFullSample(Raw(kit, late), before: async () =>
        {
            await sampled.Task;
            await between();
        });
        return (early, delayed);
    }

    private static async Task DeleteDigestsAsync(TwoServerKit kit, string logical)
    {
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var records = Records(kit, side, logical);
            await Raw(kit, side).KeyDeleteAsync([records.TokenDigest, records.PeerDigest]);
        }
    }

    // Runs work before and after the first sample of both member sets that a database answers.
    private static IDatabase AtFullSample(IDatabase database, Func<Task>? before = null, Func<Task>? after = null)
    {
        var fired = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
            script.Contains(SampleStep, StringComparison.Ordinal) && values[2] == "1" && Interlocked.Exchange(ref fired, 1) == 0
                ? RunAsync(script, keys, values, flags)
                : InterceptingProxy.Proceed);

        async Task<RedisResult> RunAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            if (before is not null)
            {
                await before();
            }

            var result = await database.ScriptEvaluateAsync(script, keys, values, flags);
            if (after is not null)
            {
                await after();
            }

            return result;
        }
    }

    private static IDatabase Recording(IDatabase database, List<string> sent) => InterceptingProxy.Wrap(database, (method, _) =>
    {
        if (method.Name.EndsWith("Async", StringComparison.Ordinal))
        {
            sent.Add(method.Name);
        }

        return InterceptingProxy.Proceed;
    });

    // The argument count of each retire script a database receives: the id and the tokens.
    private static IDatabase RetireCounting(IDatabase database, List<int> retired) => InterceptingProxy.Wrap(database, (method, args) =>
    {
        if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[], RedisValue[] values, CommandFlags] && script.Contains(RetireStep, StringComparison.Ordinal))
        {
            lock (retired)
            {
                retired.Add(values.Length);
            }
        }

        return InterceptingProxy.Proceed;
    });
}
