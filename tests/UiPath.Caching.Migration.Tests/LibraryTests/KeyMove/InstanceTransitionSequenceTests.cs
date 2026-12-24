using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The two-server transition on two real servers, with a failure injected at each step on each side.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceTransitionSequenceTests(TwoServerFixture fixture)
{
    [Theory]
    [InlineData(false, "ctlsync")]
    [InlineData(true, "ctlcommit")]
    public async Task An_expired_dst_leader_leaves_the_next_write_to_its_successor(bool reverse, string step)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        if (reverse)
        {
            var copiedBack = TwoServerKit.Target(state, KeyMoveStates.Copying, "rev") with { NPop = 1 };
            (await kit.RunAsync(state, copiedBack)).Outcome.Should().Be(TransitionOutcome.Completed);
            state = (await kit.ReadStateAsync())!;
        }

        var old = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        var next = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await old.TryHoldAsync()).Should().BeTrue();
        await kit.RawDst.KeyExpireAsync(old.Fence.Key, (TimeSpan?)null);
        (await next.TryHoldAsync()).Should().BeFalse();
        var ct = TestContext.Current.CancellationToken;
        var target = reverse
            ? TwoServerKit.Target(state, KeyMoveStates.Copied, "rev") with { NPop = 1 }
            : TwoServerKit.Target(state);
        kit.Trace.Clear();
        kit.OnExec = kind =>
        {
            if (kind == $"dst:{step}")
            {
                kit.Time.Advance(kit.Options.LeaseTtl);
                kit.RawDst.KeyDelete(old.Fence.Key);
            }
        };

        var lost = await kit.RunAsync(state, target, new SequenceOptions(HoldsLease: () => old.HoldsLease, Fence: old.Fence));

        lost.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        kit.Trace.Should().NotContain($"src:{step}");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        kit.OnExec = null;
        (await next.TryHoldAsync()).Should().BeTrue();
        (await kit.ResumeAsync(kit.Group, new SequenceOptions(HoldsLease: () => next.HoldsLease, Fence: next.Fence), ct))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src))["id"].Should().Be(target.Id);
        (await kit.RawDst.StringGetAsync(next.Fence.Key)).Should().Be((RedisValue)next.Token);
        (await kit.RawSrc.KeyExistsAsync(kit.Placement.Names(RecordSide.Src).Lead(kit.Group))).Should().BeFalse();
        (await kit.Views.SourceRaw.KeyExistsAsync(next.Fence.Key)).Should().BeFalse();
    }

    [Fact]
    public async Task A_durable_message_delivered_after_a_server_side_lease_takeover_is_refused()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var old = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await old.TryHoldAsync()).Should().BeTrue();
        await kit.RawDst.KeyExpireAsync(old.Fence.Key, (TimeSpan?)null);
        kit.OnExec = kind =>
        {
            if (kind == "dst:durable")
            {
                kit.RawDst.StringSet(old.Fence.Key, "successor");
            }
        };

        var result = await kit.RunAsync(state, TwoServerKit.Target(state), new SequenceOptions(HoldsLease: () => old.HoldsLease, Fence: old.Fence));

        old.HoldsLease.Should().BeTrue();
        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resuming_a_durable_state_reconciles_a_lost_record_before_republishing(bool source)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var target = TwoServerKit.Target(state);
        (await kit.RunAsync(state, target)).Outcome.Should().Be(TransitionOutcome.Completed);
        var (db, key) = source ? (kit.RawSrc, kit.SrcRecord) : (kit.RawDst, kit.DstRecord);
        await db.KeyDeleteAsync(key);
        kit.Trace.Clear();

        var result = await kit.ResumeAsync(kit.Group, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(source ? RecordSide.Src : RecordSide.Dst))["id"].Should().Be(target.Id);
        kit.Trace[^1].Should().Be("dst:durable");
    }

    [Fact]
    public async Task Resuming_a_durable_state_repairs_its_records_without_running_the_commit_hooks_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var target = TwoServerKit.Target(state);
        (await kit.RunAsync(state, target)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        var hooks = new List<string>();
        var refusing = new SequenceOptions(
            BeforeCommit: _ => Refuse(hooks, "before-commit", TransitionOutcome.StateChanged),
            BeforeDurable: _ => Refuse(hooks, "before-durable", TransitionOutcome.BarrierStuck),
            AfterMarker: (_, _) => Refuse(hooks, "after-marker", TransitionOutcome.BarrierStuck));

        var result = await kit.ResumeAsync(kit.Group, refusing, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        hooks.Should().BeEmpty("the hooks guarded the commit of a state that is already durable");
        (await kit.RecordAsync(RecordSide.Src)).Should().Contain(StateFields.Id, target.Id).And.Contain(StateFields.Durable, "1");
    }

    [Theory]
    [InlineData("Src")]
    [InlineData("Dst")]
    public async Task A_failover_between_commits_is_repaired_before_the_state_becomes_durable(string side)
    {
        var failed = Enum.Parse<RecordSide>(side);
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var target = TwoServerKit.Target(state, KeyMoveStates.Switching);
        kit.OnExec = kind =>
        {
            if (kind != "src:ctlcommit")
            {
                return;
            }

            kit.OnExec = null;
            kit.Generations.Change(failed);
            if (failed == RecordSide.Src)
            {
                kit.RawSrc.KeyDelete(kit.SrcRecord);
            }
            else
            {
                kit.RawDst.KeyDelete(kit.DstRecord);
                kit.RawDst.HashDelete(kit.StateKey, StateFields.CommitBegun);
            }
        };
        var options = new SequenceOptions(BeforeDurable: async ct =>
        {
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            var verified = kit.Sequence.LastFinal!;
            verified.Covers([kit.SrcRecord], [kit.DstRecord]).Should().BeTrue();
            IGenerationSource generations = kit.Generations;
            verified.Generations.Should().Be((await generations.ReadPairAsync(ct))!.Value);
            return null;
        });

        (await kit.RunAsync(state, target, options)).Outcome.Should().Be(TransitionOutcome.Completed);

        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
        (await kit.RecordAsync(RecordSide.Dst))["dur"].Should().Be("1");
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().Be(target.Id);
    }

    [Fact]
    public async Task Completing_the_group_removes_registered_token_sets_from_both_sides()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var ct = TestContext.Current.CancellationToken;
        var source = kit.Placement.Names(RecordSide.Src);
        var destination = kit.Placement.Names(RecordSide.Dst);
        RedisKey tokens = kit.StateKey.Append(":test-tokens");
        var journal = kit.Placement.Contracts(kit.SrcCapabilities, kit.DstCapabilities);
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, time, contracts: journal);
        try
        {
            foreach (var (side, database) in new[] { (RecordSide.Src, kit.RawSrc), (RecordSide.Dst, kit.RawDst) })
            {
                var intent = new ContractEvidence("t", [1], ((byte[]?)tokens)!, [2], null);
                var prepared = (await journal.PrepareAsync(kit.Group, side, intent))!.Value;
                await database.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
                await database.SetAddAsync(tokens, "t");
                (await journal.RemoveAsync(kit.Group, side, intent)).Should().Be(1);
            }

            time.Advance(TimeSpan.FromSeconds(1));
            var finish = TwoServerKit.Target(state) with { State = KeyMoveStates.Done };
            (await sequence.RunAsync(kit.Group, StateExpectation.Holding(state.Ep, state.Id, 1), finish, null, ct)).Outcome.Should().Be(TransitionOutcome.Completed);
            (await kit.RawSrc.KeyExistsAsync(tokens)).Should().BeFalse();
            (await kit.RawDst.KeyExistsAsync(tokens)).Should().BeFalse();
        }
        finally
        {
            await kit.RawSrc.KeyDeleteAsync([tokens, source.ContractJournal(kit.Group), source.ContractTokens(kit.Group)]);
            await kit.RawDst.KeyDeleteAsync([tokens, destination.ContractJournal(kit.Group), destination.ContractTokens(kit.Group)]);
        }
    }

    [Fact]
    public async Task Completion_refuses_to_clean_up_an_intent_written_after_the_tick()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var clock = kit.Time;
        var ct = TestContext.Current.CancellationToken;
        var names = kit.Placement.Names(RecordSide.Dst);
        var data = kit.StateKey.Append(":racing-data");
        var tokens = kit.StateKey.Append(":racing-tokens");
        var journal = kit.Placement.Contracts(kit.SrcCapabilities, kit.DstCapabilities, clock);
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, clock, contracts: journal);
        var first = new ContractEvidence("first", ((byte[]?)data)!, ((byte[]?)tokens)!, "before"u8.ToArray(), null);
        var next = first with { Token = "racing", Value = "after"u8.ToArray() };
        var finish = TwoServerKit.Target(state) with { State = KeyMoveStates.Done };
        try
        {
            var settled = (await journal.PrepareAsync(kit.Group, RecordSide.Dst, first)).GetValueOrDefault();
            await kit.RawDst.HashSetAsync(settled.Key, settled.Field, settled.Payload);
            await kit.RawDst.SetAddAsync(tokens, first.Token);
            (await journal.RemoveAsync(kit.Group, RecordSide.Dst, first)).Should().Be(MoveScripts.Written);
            (await journal.ReadAsync(kit.Group, ct)).Should().BeEmpty();
            var options = new SequenceOptions(ContractJournalAvailable: true, BeforeDurable: RaceAsync);

            var result = await sequence.RunAsync(kit.Group, StateExpectation.Holding(state.Ep, state.Id, 1), finish, options, ct);

            result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
            (await kit.RawDst.SetContainsAsync(tokens, next.Token)).Should().BeTrue();
            (await journal.ReadAsync(kit.Group, ct)).Should().ContainSingle(entry => entry.Evidence.Token == next.Token);
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync([data, tokens, names.ContractJournal(kit.Group), names.ContractTokens(kit.Group)]);
        }

        async Task<TransitionResult?> RaceAsync(CancellationToken cancellationToken)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            var pending = (await journal.PrepareAsync(kit.Group, RecordSide.Dst, next)).GetValueOrDefault();
            var keys = new CheckedMoveKeys(kit.DstRecord, data.Append(":fence"), data, data.Append(":marker"), tokens);
            var expected = new CheckedMoveExpectation(finish.Id, RedisValue.Null, RedisValue.Null, RedisValue.Null);
            var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
            (await scripts.CheckedEffectAsync(keys, expected, "after", MoveScripts.NoExpiry, next.Token, clock, journal: pending, cancellationToken: cancellationToken))
                .Outcome.Should().Be(CheckedMoveOutcome.Applied);
            return null;
        }
    }

    [Fact]
    public async Task A_transition_writes_the_dst_records_first_and_the_src_record_last_and_completes_on_both_servers()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Should().Equal("dst:transit", "dst:ctlsync", "src:ctlsync", "dst:cmt", "dst:ctlcommit", "src:ctlcommit", "dst:durable");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
        (await kit.RecordAsync(RecordSide.Dst))["dur"].Should().Be("1");
        kit.Reports.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_direction_change_fences_writes_prepared_under_the_previous_identity_on_both_sides(bool useScripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(SrcScripts: useScripts, DstScripts: useScripts));
        var off = await kit.SeedAsync();
        (await kit.RunAsync(off, TwoServerKit.Target(off, KeyMoveStates.Copying))).Outcome.Should().Be(TransitionOutcome.Completed);
        var forward = (await kit.ReadStateAsync())!;
        var clock = kit.Time;
        var ct = TestContext.Current.CancellationToken;
        var data = kit.StateKey.Append(":prepared-data");
        var tokens = kit.StateKey.Append(":prepared-tokens");
        var journal = kit.Placement.Contracts(kit.SrcCapabilities, kit.DstCapabilities, clock);
        var evidence = new ContractEvidence("old-direction", ((byte[]?)data)!, ((byte[]?)tokens)!, "copy"u8.ToArray(), (byte[]?)data);
        var src = (await journal.PrepareAsync(kit.Group, RecordSide.Src, evidence)).GetValueOrDefault();
        var dst = (await journal.PrepareAsync(kit.Group, RecordSide.Dst, evidence)).GetValueOrDefault();

        clock.Advance(TimeSpan.FromSeconds(1));
        var reverse = TwoServerKit.Target(forward, KeyMoveStates.Preparing, "rev");
        (await kit.RunAsync(forward, reverse)).Outcome.Should().Be(TransitionOutcome.Completed);

        var expected = new CheckedMoveExpectation(forward.Id, RedisValue.Null, RedisValue.Null, RedisValue.Null);
        var srcScripts = kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src");
        var dstScripts = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var srcKeys = new CheckedMoveKeys(kit.SrcRecord, data.Append(":fence"), data, data.Append(":marker"), tokens);
        var dstKeys = srcKeys with { Control = kit.DstRecord };
        (await srcScripts.CheckedEffectAsync(srcKeys, expected, "copy", MoveScripts.NoExpiry, evidence.Token, clock, journal: src, cancellationToken: ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Refused);
        (await dstScripts.CheckedEffectAsync(dstKeys, expected, "copy", MoveScripts.NoExpiry, evidence.Token, clock, journal: dst, cancellationToken: ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Refused);
        (await journal.ReadAsync(kit.Group, ct)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_dst_that_never_confirms_the_transit_waits_and_writes_no_record_anywhere()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstReplicaFree: false));
        kit.HideReplicas();
        var seeded = await kit.SeedAsync();

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Reports.Select(r => r.Kind).Should().Contain(["barrier_stuck", "server_unreachable"]);
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(kit.DstRecord)).Should().BeFalse();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse("the transit applied and is resumed from the stored state");
    }

    [Fact]
    public async Task An_exec_that_lost_its_reply_on_the_transit_is_never_sent_again_and_the_state_is_read_back()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Lost);
        kit.Cuts.Add(cut);
        var target = TwoServerKit.Target(seeded);

        var result = await kit.RunAsync(seeded, target);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        cut.Fired.Should().Be(1, "an uncertain EXEC is not replayed");
        kit.Trace.Count(t => t == "dst:transit").Should().Be(1);
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id, "the write applied");
        kit.Reports.Should().Contain(r => r.Kind == "barrier_stuck" && r.Detail.Contains("uncertain (applied)", StringComparison.Ordinal));
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse();
    }

    [Fact]
    public async Task A_dst_record_write_that_fails_stops_before_the_src_record_is_written()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "CTLSYNC", TwoServerKit.CutMode.Down));

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse("the Src record is last");
        kit.Trace.Should().NotContain("src:ctlsync");
    }

    [Fact]
    public async Task A_src_record_write_that_fails_leaves_the_dst_records_and_a_resume_completes_the_transition()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        var target = TwoServerKit.Target(seeded);

        (await kit.RunAsync(seeded, target)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.RecordAsync(RecordSide.Dst))["id"].Should().Be(target.Id);
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse();

        cut.Lift();
        var resumed = await kit.ResumeAsync(kit.Group, null, CancellationToken.None);

        resumed.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_src_commit_that_fails_after_the_marker_keeps_the_state_undurable_refuses_the_abandon_and_a_resume_completes()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLCOMMIT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeFalse("DURABLE needs both servers (INV-PerServerCtl)");
        state.Field(StateFields.CommitBegun).Should().Be(state.Id);
        (await kit.RecordAsync(RecordSide.Dst))["dur"].Should().Be("1", "one server alone committed");
        kit.Trace.Should().NotContain("dst:durable");

        (await kit.Sequence.AbandonAsync(kit.Group, false, 3, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);

        cut.Lift();
        (await kit.ResumeAsync(kit.Group, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
    }

    [Fact]
    public async Task An_abandon_before_the_marker_goes_back_to_the_previous_state_on_both_servers()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        cut.Lift();

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 3, null, CancellationToken.None);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        (state.State, state.Direction, state.Durable).Should().Be(("S0", "none", true));
        (await kit.RecordAsync(RecordSide.Src))["id"].Should().Be(state.Id);
        (await kit.RecordAsync(RecordSide.Dst))["id"].Should().Be(state.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_abandon_is_refused_when_a_record_of_either_server_shows_dur_1_at_the_ep(bool onSrc)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        var target = TwoServerKit.Target(seeded);
        (await kit.RunAsync(seeded, target)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        cut.Lift();
        (await kit.ResumeAsync(kit.Group, new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck))), CancellationToken.None))
            .Outcome.Should().Be(TransitionOutcome.BarrierStuck);

        // Both servers hold the target at dur=0 and there is no marker; one record is committed by hand.
        await (onSrc ? kit.RawSrc : kit.RawDst).HashSetAsync(onSrc ? kit.SrcRecord : kit.DstRecord, "dur", "1");

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 3, null, CancellationToken.None);

        result.Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id, "nothing was written");
    }

    [Fact]
    public async Task A_resume_of_a_durable_state_repeats_durable_and_completes()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Clear();

        var result = await kit.ResumeAsync(kit.Group, null, CancellationToken.None);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Should().Equal("dst:durable");
    }

    [Fact]
    public async Task A_src_record_at_the_same_ep_under_another_id_is_an_identity_conflict_and_the_transition_goes_no_further()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, [new("ep", target.Ep), new("id", "other"), new("dur", "0")]);

        var result = await kit.RunAsync(seeded, target);

        result.Outcome.Should().Be(TransitionOutcome.IdentityConflict);
        kit.Trace.Should().NotContain("dst:cmt");
    }

    [Fact]
    public async Task A_src_record_at_a_higher_ep_is_an_identity_conflict_not_a_silent_resume()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, [new("ep", target.Ep + 5), new("id", "newer"), new("dur", "1")]);

        var result = await kit.RunAsync(seeded, target);

        result.Outcome.Should().Be(TransitionOutcome.IdentityConflict);
    }

    [Fact]
    public async Task A_connection_event_after_the_records_were_written_verifies_both_servers_again_before_the_claim_opens()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        int? afterWrites = null;
        int? atMarker = null;
        kit.OnExec = exec =>
        {
            if (exec == "src:ctlsync")
            {
                afterWrites ??= kit.VerifyReads;
                kit.Views.Changes.Observe(RecordSide.Dst);
            }
            else if (exec == "dst:cmt")
            {
                atMarker ??= kit.VerifyReads;
            }
        };

        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.Completed);

        // Counted, not compared with a second run: a new connection may raise a configuration change of its own, so no run is sure to be quiet.
        var records = kit.Placement.Control(RecordSide.Src, kit.Group).Count + kit.Placement.Control(RecordSide.Dst, kit.Group).Count;
        (atMarker - afterWrites).Should().Be(2 * records, "a change on either side forces a second full verification of both servers before the commit marker");
    }

    [Fact]
    public async Task A_controller_that_lost_its_lease_writes_nothing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded), new SequenceOptions(HoldsLease: () => lease.HoldsLease, Fence: lease.Fence));

        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        kit.Trace.Should().BeEmpty();
    }

    [Fact]
    public async Task The_condition_form_of_a_side_without_scripts_runs_the_same_transition()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(SrcScripts: false, DstScripts: false));
        var seeded = await kit.SeedAsync();
        const string generation = "forward-generation";
        var target = TwoServerKit.Target(seeded) with { Set = [(StateFields.Fg, generation)] };

        var result = await kit.RunAsync(seeded, target);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var record = await kit.RecordAsync(side);
            record["dur"].Should().Be("1");
            record.Should().Contain(StateFields.Fg, generation);
        }

        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.Field(StateFields.PrevFg).Should().Be(generation);
    }

    [Fact]
    public async Task A_resume_after_the_marker_completes_even_when_the_dst_has_fewer_replicas_than_expected()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        kit.HideReplicas();
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLCOMMIT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        cut.Lift();

        // The resume expects a replica the Dst does not have: before the marker dst_preflight would stop it, from the marker on the completion never aborts.
        var options = new KeyMoveStateOptions { BarrierRetries = 2, BarrierWait = TimeSpan.FromSeconds(2), ExpectedReplicasPerMaster = 1 };
        var reports = new List<string>();
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, options, kit.Time, (kind, _) => reports.Add(kind), replicas: TwoServerKit.UnconfirmedModes());
        (await sequence.DstPreflightAsync(kit.Group, CancellationToken.None)).Ok.Should().BeFalse("the Dst has no replica");

        (await sequence.ResumeAsync(kit.Group, kit.WithGateRecovery(null), CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);

        reports.Should().NotContain("dst_preflight");
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_stored_mode_the_dst_check_passes_a_hidden_list_only_when_the_writes_wait(bool probed)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "The destination must list no replica.");
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var options = kit.Options with { ExpectedReplicasPerMaster = 1 };
        var rules = new ReplicaRules(Substitute.For<IReplicaModes>(), _ => probed);
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, options, kit.Time, null, replicas: rules);

        var result = await sequence.DstPreflightAsync(kit.Group, TestContext.Current.CancellationToken);

        IEnumerable<string> wanted = probed ? [] : [KeyMoveGateIds.DstReplicaUnhealthy];
        result.Failures.Select(failure => failure.Code).Should().Equal(wanted);
    }

    [Fact]
    public async Task A_dst_with_fewer_replicas_than_expected_fails_the_preflight_and_nothing_is_written_to_the_src()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(ExpectedReplicas: 1, UnconfirmedDst: true));
        kit.HideReplicas();
        var seeded = await kit.SeedAsync();

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Contain("dst_preflight");
        kit.Reports.Should().Contain(r => r.Kind == "dst_preflight");
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse();
        kit.Trace.Should().NotContain("src:ctlsync");
    }

    [Fact]
    public async Task A_dst_read_that_outlasts_the_preflight_timeout_on_the_injected_clock_fails_the_preflight()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        kit.BeforeDstHashGetAll = () => kit.Time.Advance(kit.Options.DstPreflightTimeout);

        var result = await kit.Sequence.DstPreflightAsync(kit.Group, CancellationToken.None);

        result.Failures.Should().Contain(f => f.Code == KeyMoveGateIds.DstPreflightTimeout);
    }

    [Fact]
    public async Task A_dst_that_passes_the_preflight_lets_the_src_write_follow()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();

        (await kit.Sequence.DstPreflightAsync(kit.Group, CancellationToken.None)).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task A_real_replica_on_the_src_confirms_every_write_and_nothing_is_skipped()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(UseReplicaSrc: true, SrcReplicaFree: false));
        var seeded = await kit.SeedAsync();

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        result.WaitSkipped.Should().BeFalse();
    }

    private static Task<TransitionResult?> Refuse(List<string> calls, string hook, TransitionOutcome outcome)
    {
        calls.Add(hook);
        return Task.FromResult<TransitionResult?>(new TransitionResult(outcome, Detail: $"{hook} refused"));
    }
}
