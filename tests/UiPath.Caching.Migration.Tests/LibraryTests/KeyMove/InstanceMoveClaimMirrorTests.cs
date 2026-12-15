using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Mirror-first PEND, generation-bound read-back, recovery and settlement across Redis instances.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClaimMirrorTests(TwoServerFixture fixture)
{
    private const string Token = "0123456789abcdef0123456789abcdef";

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_delayed_mirror_open_preserves_the_successors_settled_claim(bool scripts, bool restore)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var ct = TestContext.Current.CancellationToken;
        var (first, _) = Claim(kit);
        var (successor, _) = Claim(kit);
        var group = kit.Group;
        var key = kit.Placement.Claim(RecordSide.Dst).Key;
        var field = "imd:" + group;
        (await first.PendAsync(group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        if (restore)
        {
            (await first.OpenAsync(group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
            kit.Generations.Change(RecordSide.Dst);
            await kit.RawDst.HashSetAsync(key, field, $"idle|{MoveScripts.NewNonce()}|inst|");
        }

        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deliver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task Pause()
        {
            kit.BeforeExecAsync = null;
            kit.BeforeDstClaimWatchExecAsync = null;
            paused.SetResult();
            return deliver.Task;
        }

        if (scripts)
        {
            kit.BeforeExecAsync = step => step == "dst:claim" ? Pause() : Task.CompletedTask;
        }
        else
        {
            kit.BeforeDstClaimWatchExecAsync = Pause;
        }

        var delayed = first.OpenAsync(group, Token, restore, null, ct);
        var next = MoveScripts.NewNonce();
        try
        {
            (await Task.WhenAny(paused.Task, delayed).WaitAsync(ct)).Should().BeSameAs(paused.Task);
            (await successor.OpenAsync(group, Token, restore, null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.CertifyAsync(group, Token, 7, KeyMoveStates.Off, null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.ReleaseIdleAsync(group, Token, null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.PendAsync(group, next, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.OpenAsync(group, next, false, null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.CertifyAsync(group, next, 8, KeyMoveStates.Off, null, ct)).Should().Be(ClaimOutcome.Done);
            (await successor.ReleaseIdleAsync(group, next, null, ct)).Should().Be(ClaimOutcome.Done);
        }
        finally
        {
            deliver.TrySetResult();
            await delayed;
        }

        (await kit.RawDst.HashGetAsync(key, field)).ToString().Should().Be($"idle|{next}|inst|8:S0");
        (await delayed).Should().NotBe(ClaimOutcome.Done);
    }

    [Fact]
    public async Task The_instance_driver_refuses_before_claim_acquisition_without_guarded_activation()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: false));
        var ct = TestContext.Current.CancellationToken;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync(TwoServerFixture.Dst!, static async config => await ConnectionMultiplexer.ConnectAsync(config));
        await using var driverKit = await DriverKit.CreateAsync(redis, wrapSequence: _ => kit.Sequence);
        driverKit.Facts.Claims = true;
        var initial = await driverKit.PrepareAsync();
        var group = driverKit.Group;
        var stateKey = kit.Placement.State(group).Key;
        var fence = new LeaseFence(kit.Placement.Lead(group).Key, MoveScripts.NewNonce());
        driverKit.Fence = fence;
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        // The instance token store has its own state key on the same Dst.
        await kit.RawDst.HashSetAsync(stateKey, StateFields.Id, initial.Id);
        var (claim, _) = Claim(kit, tokens: true);
        try
        {
            var step = await driverKit.CreateDriver(claim).StepAsync(group, ct);

            step!.Plan.Kind.Should().Be(StepKind.Transit);
            (await kit.Tokens.ReadAsync(group, ct)).Should().BeNull();
            var stored = await driverKit.StateAsync();
            stored.Id.Should().Be(initial.Id);
            stored.Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:guarded_activation_unavailable");
            (await kit.RawSrc.HashExistsAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + group)).Should().BeFalse();
            (await kit.RawDst.HashExistsAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + group)).Should().BeFalse();
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync([stateKey, fence.Key]);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delayed_mirror_pend_cannot_replace_the_successors_settled_claim(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var ct = TestContext.Current.CancellationToken;
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, ct))!;
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task Pause()
        {
            kit.BeforeExecAsync = null;
            kit.BeforeDstHashGetAllAsync = null;
            paused.SetResult();
            return release.Task;
        }

        if (scripts)
        {
            kit.BeforeExecAsync = step => step == "dst:claim" ? Pause() : Task.CompletedTask;
        }
        else
        {
            kit.BeforeDstHashGetAllAsync = Pause;
        }

        var delayed = first.PendAsync(kit.Group, token, "inst", null, ct);
        var next = string.Empty;
        try
        {
            (await Task.WhenAny(paused.Task, delayed).WaitAsync(ct)).Should().BeSameAs(paused.Task);
            var (retry, _) = Claim(kit, tokens: true);
            (await retry.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
            (await retry.ReleaseIdleAsync(kit.Group, token, null, ct)).Should().Be(ClaimOutcome.Done);
            (await kit.Tokens.ClearOwnedAsync(kit.Group, token, uncertaintyOnly: false, null, ct)).Should().BeTrue();

            next = (await retry.AcquireTokenAsync(kit.Group, null, ct))!;
            next.Should().NotBe(token);
            (await retry.PendAsync(kit.Group, next, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
            (await retry.ReleaseIdleAsync(kit.Group, next, null, ct)).Should().Be(ClaimOutcome.Done);
        }
        finally
        {
            release.TrySetResult();
            await delayed;
        }

        (await delayed).Should().Be(ClaimOutcome.Refused);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"idle|{next}|inst|");
        (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().Be($"idle|{next}|inst|");
    }

    [Fact]
    public async Task An_instance_move_requiring_guarded_activation_refuses_before_transit_with_eval_disabled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: false));
        var state = await kit.SeedAsync();
        var beforeCommit = 0;
        var options = new SequenceOptions(
            BeforeCommit: _ =>
            {
                beforeCommit++;
                return Task.FromResult<TransitionResult?>(null);
            },
            AfterMarker: static (_, _) => Task.FromResult<TransitionResult?>(null));

        var outcome = await kit.RunAsync(state, TwoServerKit.Target(state) with { Claim = Token }, options);

        var stored = (await kit.ReadStateAsync())!;
        stored.Id.Should().Be(state.Id);
        stored.Claim.Should().BeEmpty();
        stored.Field(StateFields.CommitBegun).Should().BeEmpty();
        beforeCommit.Should().Be(0);
        outcome.Detail.Should().Be("guarded_activation_unavailable");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Successful_mirror_pend_without_read_back_sends_no_source_pend(bool unreadable)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var dstKey = kit.Placement.Claim(RecordSide.Dst).Key;
        var mirror = "imd:" + kit.Group;
        var read = false;
        kit.BeforeDstHashGetAll = () =>
        {
            kit.BeforeDstHashGetAll = null;
            kit.RawDst.HashGet(dstKey, mirror).ToString().Should().Be($"pend|{Token}|inst|");
            read = true;
            if (unreadable)
            {
                throw new TimeoutException("the mirror read failed after PEND applied");
            }

            kit.RawDst.HashDelete(dstKey, mirror);
        };

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        read.Should().BeTrue();
        (await kit.RawSrc.HashGetAllAsync(kit.Placement.Claim(RecordSide.Src).Key)).Should().BeEmpty();
    }

    [Fact]
    public async Task The_instance_fallback_keeps_a_legacy_commit_marker_inactive_when_eval_is_disabled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: false));
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit);
        var state = await kit.SeedAsync();
        var target = TwoServerKit.Target(state) with { Claim = Token };
        (await claim.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        var fallback = new MoveScripts(kit.RawDst, false, kit.DstCapabilities.Version);
        (await fallback.TransitAsync(kit.StateKey, StateKit.Expecting(state), target)).Should().Be(MoveScripts.Written);
        (await fallback.CommitBeginAsync(kit.StateKey, target.Id)).Should().Be(MoveScripts.Written);
        var markerReads = 0;
        var options = new SequenceOptions(BeforeCommit: Hook(claim, kit, Token), AfterMarker: async (proof, token) =>
        {
            var stopped = await claim.CommitGuardAsync(kit.Group, Token, proof, token);
            stopped.Should().BeNull();
            if (++markerReads == 2)
            {
                var staged = (await kit.ReadStateAsync())!;
                staged.Field(StateFields.CommitBegun).Should().Be(target.Id);
                staged.Durable.Should().BeFalse();
            }

            return stopped;
        });

        var result = await kit.ResumeAsync(kit.Group, options, ct);

        markerReads.Should().Be(2);
        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        kit.Reports.Should().ContainSingle(r => r.Kind == "barrier_stuck");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task Promotion_after_the_marker_guard_cannot_publish_with_only_the_mirror_open()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit);
        var state = await kit.SeedAsync();
        await claim.PendAsync(kit.Group, Token, "inst", null, ct);
        var field = "im:" + kit.Group;
        var key = kit.Placement.Claim(RecordSide.Src).Key;
        var promote = true;
        kit.BeforeExecAsync = async step =>
        {
            if (promote && step.EndsWith(":ctlcommit", StringComparison.Ordinal))
            {
                promote = false;
                await kit.RawSrc.HashDeleteAsync(key, field);
                kit.Generations.Change(RecordSide.Src);
                kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Src, "claim", TwoServerKit.CutMode.Down));
            }
        };
        var options = new SequenceOptions(BeforeCommit: Hook(claim, kit, Token), AfterMarker: (proof, token) => claim.CommitGuardAsync(kit.Group, Token, proof, token));

        (await kit.RunAsync(state, TwoServerKit.Target(state) with { Claim = Token }, options)).Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        promote.Should().BeFalse();
        kit.Cuts.Single().Lift();

        (await kit.ResumeAsync(kit.Group, options, ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawSrc.HashGetAsync(key, field)).ToString().Should().Be($"open|{Token}|inst|");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Activation_waits_for_both_open_claims_after_late_source_promotion(bool duringFinalRead)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit);
        var state = await kit.SeedAsync();
        await claim.PendAsync(kit.Group, Token, "inst", null, ct);
        var field = "im:" + kit.Group;
        var key = kit.Placement.Claim(RecordSide.Src).Key;
        var dstReads = 0;
        var promoted = false;
        var cut = new TwoServerKit.Cut(RecordSide.Src, "claim", TwoServerKit.CutMode.Down);
        void Promote()
        {
            if (promoted)
            {
                return;
            }

            promoted = true;
            kit.RawSrc.HashDelete(key, field);
            kit.Generations.Change(RecordSide.Src);
            kit.Cuts.Add(cut);
        }

        kit.Generations.Rewrite = (side, _, actual) =>
        {
            if (duringFinalRead && side == RecordSide.Dst && kit.Trace.Contains("src:ctlcommit") && ++dstReads == 3)
            {
                kit.Generations.Rewrite = null;
                Promote();
            }

            return actual;
        };
        kit.OnExec = step =>
        {
            if (!duringFinalRead && step == "dst:durable")
            {
                kit.Generations.Rewrite = null;
                Promote();
            }
        };
        var options = new SequenceOptions(BeforeCommit: Hook(claim, kit, Token), AfterMarker: (proof, token) => claim.CommitGuardAsync(kit.Group, Token, proof, token));

        (await kit.RunAsync(state, TwoServerKit.Target(state) with { Claim = Token }, options)).Outcome.Should().NotBe(TransitionOutcome.Completed);
        promoted.Should().BeTrue();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        cut.Lift();
        (await kit.ResumeAsync(kit.Group, options, ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawSrc.HashGetAsync(key, field)).ToString().Should().Be($"open|{Token}|inst|");
    }

    [Fact]
    public async Task A_superseded_leader_cannot_retire_the_successors_mirror_pending_claim()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var ct = TestContext.Current.CancellationToken;
        var old = new LeaseFence(kit.LibraryPrefix + "lease", MoveScripts.NewNonce());
        var next = old with { Token = MoveScripts.NewNonce() };
        await kit.RawDst.StringSetAsync(old.Key, old.Token);
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, old, ct))!;
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        var writes = 0;
        ClaimOutcome? nextPend = null;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:claim" && ++writes == 2)
            {
                kit.BeforeExecAsync = null;
                await kit.RawDst.StringSetAsync(next.Key, next.Token);
                var (successor, _) = Claim(kit, tokens: true);
                (await successor.AcquireTokenAsync(kit.Group, next, ct)).Should().Be(token);
                nextPend = await successor.PendAsync(kit.Group, token, "inst", next, ct);
            }
        };

        (await first.PendAsync(kit.Group, token, "inst", old, ct)).Should().Be(ClaimOutcome.Failed);
        writes.Should().Be(2);
        var source = await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group);
        var mirror = await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group);
        nextPend.Should().Be(ClaimOutcome.Refused);
        source.ToString().Should().Be($"idle|{token}|inst|");
        mirror.ToString().Should().Be($"idle|{token}|inst|");
    }

    [Fact]
    public async Task A_destination_promotion_that_loses_only_the_mark_cannot_discard_the_mirror()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var ct = TestContext.Current.CancellationToken;
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, ct))!;
        Func<Task>? deliver = null;
        kit.DelayPend = send => deliver = send;
        (await first.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.PendUncertain);
        kit.Generations.Change(RecordSide.Dst);
        var (retry, _) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        (await retry.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);

        await deliver!();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{token}|inst|");
        (await kit.Tokens.ReadAsync(kit.Group, ct))!.Token.Should().Be(token);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_late_source_pend_stays_fenced_after_mirror_retirement_and_a_later_settlement(bool successor, bool sameGroup)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit, tokens: true);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, ct))!;
        Func<Task>? deliver = null;
        kit.DelayPend = send => deliver = send;
        (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        await src.OpenAsync("rt:competing", MoveScripts.NewNonce(), "rt", restore: true, confirm: false);
        (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Refused);
        (await kit.Tokens.ReadAsync(kit.Group, ct))!.Token.Should().Be(token);

        kit.Time.Advance(kit.Options.ClaimPendHold);
        (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Refused);
        (await src.ReadFieldAsync("im:" + kit.Group, ct)).Should().Be($"idle|{token}|inst|");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"idle|{token}|inst|");
        (await kit.Tokens.ReadAsync(kit.Group, ct)).Should().BeNull();

        if (!successor)
        {
            await deliver!();
            (await src.ReadFieldAsync("im:" + kit.Group, ct)).Should().Be($"idle|{token}|inst|");
            return;
        }

        var competitor = await src.ReadFieldAsync("rt:competing", ct);
        (await src.DropAsync("rt:competing", competitor!, "release competing claim")).Should().Be(ClaimCodes.Done);
        var group = sameGroup ? kit.Group : kit.Group + "-next";
        if (!sameGroup)
        {
            await kit.RawDst.HashSetAsync(kit.Placement.State(group).Key, StateFields.Id, MoveScripts.NewNonce());
        }

        var next = (await claim.AcquireTokenAsync(group, null, ct))!;
        next.Should().NotBe(token);
        (await claim.PendAsync(group, next, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.ReleaseIdleAsync(group, next, null, ct)).Should().Be(ClaimOutcome.Done);

        await deliver!();
        (await src.ReadFieldAsync("im:" + kit.Group, ct)).Should().Be(sameGroup ? $"idle|{next}|inst|" : null);
        (await src.ReadFieldAsync("im:" + group, ct)).Should().Be($"idle|{next}|inst|");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + group)).ToString().Should().Be($"idle|{next}|inst|");
    }

    [Fact]
    public async Task A_pend_with_no_stored_acquisition_cannot_write_a_mirror()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (claim, _) = Claim(kit, tokens: true);
        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);
        (await kit.RawDst.HashExistsAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).Should().BeFalse();
    }

    [Fact]
    public async Task An_empty_read_after_a_retry_cannot_discard_the_mirror_of_an_earlier_delayed_pend()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var ct = TestContext.Current.CancellationToken;
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, ct))!;
        Func<Task>? deliver = null;
        kit.DelayPend = send => deliver = send;
        (await first.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);
        var (retry, _) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        (await retry.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);

        await deliver!();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{token}|inst|");
        (await kit.Tokens.ReadAsync(kit.Group, ct))!.Token.Should().Be(token);
        (await retry.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task Settlement_does_not_finish_after_the_source_rolls_back_between_writes(bool close, bool generationChanges)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var state = await rk.MoveToS1Async();
        await rk.Steps.CertifyAsync(kit.Group, Token, state.Ep, close ? KeyMoveStates.Done : KeyMoveStates.Off, null, ct);
        var source = await rk.SrcFieldAsync();
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:claim")
            {
                kit.BeforeExecAsync = null;
                await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, source);
                if (generationChanges)
                {
                    kit.Generations.Change(RecordSide.Src);
                }
            }
        };
        var settlement = close ? await rk.Steps.CloseAsync(kit.Group, Token, ct) : await rk.Steps.ReleaseIdleAsync(kit.Group, Token, null, ct);

        settlement.Should().NotBe(ClaimOutcome.Done);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, ct)).Should().NotBeNull();
        settlement = close ? await rk.Steps.CloseAsync(kit.Group, Token, ct) : await rk.Steps.ReleaseIdleAsync(kit.Group, Token, null, ct);
        settlement.Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task A_mirror_pend_that_cannot_be_read_back_starts_no_src_claimpend_and_raises_pend_wait_unavailable()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down));

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        alerts.Should().ContainSingle(a => a.Code == "pend_wait_unavailable");
        (await kit.RawSrc.HashGetAllAsync(kit.Placement.Claim(RecordSide.Src).Key)).Should().BeEmpty("the Src CLAIMPEND does not start without a confirmed mirror pend");
        (await claim.StatusAsync(kit.Group, Token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Absent);
    }

    [Fact]
    public async Task A_mirror_without_replica_confirmation_can_pend_open_and_close()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<(string Group, string Code, string Detail)>();

        // These connections cannot prove a replication barrier.
        await using var source = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await using var destination = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var src = new ClaimStore(source.GetDatabase().WithKeyPrefix(kit.SrcPrefix), kit.Placement.Claim(RecordSide.Src).Key, true, kit.SrcCapabilities.Version);
        var dst = new ClaimStore(destination.GetDatabase(), kit.Placement.Claim(RecordSide.Dst).Key, true, kit.DstCapabilities.Version);
        var claim = new InstanceMoveClaim(src, dst, kit.Generations, kit.Time, kit.Options, _ => true, (g, c, d) => alerts.Add((g, c, d)));

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        alerts.Should().BeEmpty();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"open|{Token}|inst|");
        (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().Be($"open|{Token}|inst|");
        (await claim.CertifyAsync(kit.Group, Token, 12, KeyMoveStates.Done, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        (await claim.CloseAsync(kit.Group, Token, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"closed|{Token}|inst|12:S5");
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    public async Task Either_survivor_blocks_two_other_claimants_until_restart_repairs_and_releases(bool source, bool secondOnSource, bool acknowledged)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (original, _) = Claim(kit);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var dst = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var local = source ? src : dst;
        var localDb = source ? kit.RawSrc : kit.RawDst;
        var lost = (source ? "im:" : "imd:") + kit.Group;

        (await original.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await original.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
        kit.Generations.Change(source ? RecordSide.Src : RecordSide.Dst);
        if (!acknowledged)
        {
            await localDb.HashDeleteAsync(local.Key, lost);
        }

        var evidence = new InstanceClaimEvidence(src, dst, kit.Generations);
        (await TryRouterPendAsync(kit, evidence, source, "first", ct)).Should().Be(ClaimOutcome.Refused);
        (await TryRouterPendAsync(kit, evidence, secondOnSource, "second", ct)).Should().Be(ClaimOutcome.Refused);
        (await local.ReadAsync()).Live.Select(move => move.Key).Should().NotContain(["rt:first", "rt:second"]);

        var (restarted, _) = Claim(kit);
        (await restarted.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
        (await local.ReadFieldAsync(lost, ct)).Should().Be($"open|{Token}|inst|");
        (await restarted.CertifyAsync(kit.Group, Token, 12, KeyMoveStates.Off, null, ct)).Should().Be(ClaimOutcome.Done);
        (await restarted.ReleaseIdleAsync(kit.Group, Token, null, ct)).Should().Be(ClaimOutcome.Done);
        (await restarted.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Refused);
        (await TryRouterPendAsync(kit, evidence, source, "first", ct)).Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task Close_requires_matching_certificates_and_can_finish_after_a_partial_close()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var dst = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var authority = "im:" + kit.Group;
        var mirror = "imd:" + kit.Group;
        (await claim.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);

        await src.CertifyAsync(authority, Token, 12, swept: true);
        (await claim.CloseAsync(kit.Group, Token, ct)).Should().Be(ClaimOutcome.Refused);
        (await src.ReadFieldAsync(authority, ct)).Should().Be($"open|{Token}|inst|12:S5");
        await dst.CertifyAsync(mirror, Token, 11, swept: true);
        (await claim.CloseAsync(kit.Group, Token, ct)).Should().Be(ClaimOutcome.Refused);

        (await claim.CertifyAsync(kit.Group, Token, 12, KeyMoveStates.Done, null, ct)).Should().Be(ClaimOutcome.Done);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down, times: 1);
        kit.Cuts.Add(cut);
        (await claim.CloseAsync(kit.Group, Token, ct)).Should().Be(ClaimOutcome.Failed);
        (await src.ReadFieldAsync(authority, ct)).Should().Be($"closed|{Token}|inst|12:S5");
        (await dst.ReadFieldAsync(mirror, ct)).Should().Be($"open|{Token}|inst|12:S5");
        (await claim.CloseAsync(kit.Group, Token, ct)).Should().Be(ClaimOutcome.Done);
        (await dst.ReadFieldAsync(mirror, ct)).Should().Be($"closed|{Token}|inst|12:S5");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Pend_refuses_evidence_straddling_a_failover_of_either_instance(bool srcChanged)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var key = kit.Placement.Claim(RecordSide.Src).Key;
        var reads = 0;
        kit.BeforeDstHashGetAll = () =>
        {
            if (kit.RawSrc.HashExists(key, "im:" + kit.Group) && ++reads == 1)
            {
                kit.Generations.Change(srcChanged ? RecordSide.Src : RecordSide.Dst);
            }
        };

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);
        reads.Should().Be(1, "the remote read must follow the local pend");
        (await kit.RawDst.HashGetAsync(key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{Token}|inst|");
        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task A_mirror_pend_whose_reply_was_lost_starts_no_src_step_and_the_retry_reads_back_and_completes()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Lost, times: 1);
        kit.Cuts.Add(cut);

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);
        cut.Fired.Should().Be(1);
        (await kit.RawSrc.HashGetAllAsync(kit.Placement.Claim(RecordSide.Src).Key)).Should().BeEmpty();

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        alerts.Should().ContainSingle(a => a.Code == "pend_wait_unavailable");
        (await claim.StatusAsync(kit.Group, Token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Pending);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|");
    }

    [Fact]
    public async Task A_mirror_pend_with_a_lost_reply_that_the_dst_loses_is_written_again_by_the_retry_before_the_src_pend()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var key = kit.Placement.Claim(RecordSide.Dst).Key;
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Lost, times: 1);
        kit.Cuts.Add(cut);
        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        // The Dst fails over to a replica that never had the write: the mirror field is gone.
        await kit.RawDst.HashDeleteAsync(key, "imd:" + kit.Group);

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        (await kit.RawDst.HashGetAsync(key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{Token}|inst|");
        (await claim.StatusAsync(kit.Group, Token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Pending);
        alerts.Should().ContainSingle(a => a.Code == "pend_wait_unavailable");
    }

    [Fact]
    public async Task A_src_pend_that_is_refused_releases_the_mirror_pend_so_the_next_token_is_not_refused_by_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        (await src.PendAsync("im:other", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "inst", string.Empty)).Should().Be(ClaimCodes.Done);

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);

        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("idle|");
    }

    [Fact]
    public async Task A_src_pend_whose_reply_was_lost_is_read_back_and_counts_as_pended_with_the_mirror_kept()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Lost, times: 1);

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done, "the Src shows the pend under the token");

        kit.SrcPendCut.Fired.Should().Be(1);
        alerts.Should().BeEmpty();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{Token}|inst|");
        (await claim.StatusAsync(kit.Group, Token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Pending);
    }

    [Fact]
    public async Task A_src_pend_whose_reply_was_lost_and_that_the_read_back_does_not_show_keeps_the_mirror_pend_and_raises_claim_pend_uncertain()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var srcKey = kit.Placement.Claim(RecordSide.Src).Key;
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Lost, times: 1);

        // The pend applied and is gone again when the Src is read: the command may still land, so the mirror stays for this attempt.
        kit.BeforeSrcHashGetAll = () => kit.RawSrc.HashDelete(srcKey, "im:" + kit.Group);
        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        kit.SrcPendCut.Fired.Should().Be(1);
        alerts.Select(a => a.Code).Should().Equal("claim_pend_uncertain");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{Token}|inst|", "the mirror stays");
        kit.BeforeSrcHashGetAll = null;
        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done, "the retry with the same token finds both pends");
    }

    [Fact]
    public async Task A_src_pend_that_was_never_sent_releases_the_mirror_pend()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);

        (await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        alerts.Should().BeEmpty();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("idle|");
        (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().Be($"idle|{Token}|inst|");
    }

    [Fact]
    public async Task An_open_read_back_records_the_generation_and_a_second_open_in_that_generation_raises_no_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var ct = TestContext.Current.CancellationToken;
        await claim.PendAsync(kit.Group, Token, "inst", null, ct);

        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, ct))!.Value;
        (await claim.CommitGuardAsync(kit.Group, Token, new ConnectionProof(1, generation.RunId, generation.ReplicationId), ct)).Should().BeNull("both OPEN claims were read back in their generations");
        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);

        alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_mirror_open_that_cannot_be_read_back_holds_the_commit_even_past_the_marker()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var seeded = await kit.SeedAsync();
        var token = Token;
        await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken);
        var options = new SequenceOptions(BeforeCommit: Hook(claim, kit, token));
        var srcCommit = new TwoServerKit.Cut(RecordSide.Src, "CTLCOMMIT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(srcCommit);
        var stopped = await kit.RunAsync(seeded, TwoServerKit.Target(seeded), options);
        stopped.Outcome.Should().Be(TransitionOutcome.CommitIncomplete, "the marker is written and a record write did not take");
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().Be((await kit.ReadStateAsync())!.Id);
        srcCommit.Lift();
        var mirror = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(mirror);
        var commitsBefore = kit.Trace.Count(t => t == "dst:ctlcommit");

        var blocked = await kit.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken);

        blocked.Outcome.Should().Be(TransitionOutcome.BarrierStuck, "past the marker the mirror OPEN is the one step that is never skipped");
        kit.Trace.Count(t => t == "dst:ctlcommit").Should().Be(commitsBefore, "no commit step ran while the mirror was open-unconfirmed");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        alerts.Should().Contain(a => a.Code == "mirror_open_unavailable");

        mirror.Lift();
        (await kit.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_dst_generation_change_after_open_holds_the_commit_until_the_repair_reads_back()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var key = kit.Placement.Claim(RecordSide.Dst).Key;
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        alerts.Should().BeEmpty();

        // The Dst fails over to a replica that lost the mirror, and the repair cannot be confirmed yet.
        kit.Generations.Change(RecordSide.Dst);
        await kit.RawDst.HashDeleteAsync(key, "imd:" + kit.Group);
        var down = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(down);

        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed);
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed, "having seen the new generation is not a repair");

        alerts.Select(a => a.Code).Should().Equal("mirror_repair_pending", "mirror_repair_pending");
        down.Lift();
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        (await kit.RawDst.HashGetAsync(key, "imd:" + kit.Group)).ToString().Should().Be($"open|{Token}|inst|");
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        alerts.Should().HaveCount(2, "the repaired generation is the new baseline");
    }

    [Fact]
    public async Task A_dst_generation_that_changes_while_the_mirror_is_opened_is_not_recorded_and_blocks()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        var afterOpen = kit.Generations.Reads(RecordSide.Dst) + 2;
        kit.Generations.Rewrite = (side, count, real) => side == RecordSide.Dst && count == afterOpen && real is { } g ? g with { RunId = g.RunId + "#moved" } : real;

        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed);

        alerts.Should().ContainSingle(a => a.Code == "mirror_open_unavailable");
        kit.Generations.Rewrite = null;
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_mirror_that_the_dst_does_not_show_open_under_this_token_after_the_write_is_not_recorded_and_blocks(bool otherToken)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var key = kit.Placement.Claim(RecordSide.Dst).Key;
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        kit.BeforeDstHashGetAll = () =>
        {
            if (otherToken)
            {
                kit.RawDst.HashSet(key, "imd:" + kit.Group, "open|fedcba9876543210fedcba9876543210|inst|");
            }
            else
            {
                kit.RawDst.HashDelete(key, "imd:" + kit.Group);
            }
        };

        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed);

        alerts.Should().ContainSingle(a => a.Code == "mirror_open_unavailable");
        kit.BeforeDstHashGetAll = null;
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(otherToken ? ClaimOutcome.DoneUnconfirmed : ClaimOutcome.Done, "the next open writes the mirror again, and another token's open on the Dst is a conflict");
    }

    [Fact]
    public async Task An_unknown_dst_generation_is_never_unchanged_and_holds_the_commit_with_the_alert_of_its_state()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        kit.Generations.Unknown(RecordSide.Dst, true);

        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed);
        kit.Generations.Unknown(RecordSide.Dst, false);
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        kit.Generations.Unknown(RecordSide.Dst, true);
        (await claim.OpenAsync(kit.Group, Token, false, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.DoneUnconfirmed);

        alerts.Select(a => a.Code).Should().Equal("mirror_open_unavailable", "mirror_repair_pending");
    }

    [Fact]
    public async Task A_dst_generation_change_holds_the_commit_of_a_sequence_until_the_mirror_is_repaired()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var seeded = await kit.SeedAsync();
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        var options = new SequenceOptions(BeforeCommit: Hook(claim, kit, Token));
        var cmt = new TwoServerKit.Cut(RecordSide.Dst, "CMT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cmt);
        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded), options)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var cmtBefore = kit.Trace.Count(t => t == "dst:cmt");
        kit.Generations.Change(RecordSide.Dst);
        var down = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(down);
        cmt.Lift();

        (await kit.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);

        kit.Trace.Count(t => t == "dst:cmt").Should().Be(cmtBefore, "CMT waits for the repair");
        alerts.Should().Contain(a => a.Code == "mirror_repair_pending");
        down.Lift();
        (await kit.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Count(t => t == "dst:cmt").Should().Be(cmtBefore + 1);
    }

    [Fact]
    public async Task A_retry_by_a_fresh_run_after_a_lost_mirror_pend_reply_reuses_the_stored_token_and_is_not_refused_by_the_surviving_pend()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendToken)).ToString().Should().Be(token, "the token is stored before anything is pended");
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Lost, times: 1));
        (await first.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        // Another run of the driver, with nothing in memory.
        var (second, alerts) = Claim(kit, tokens: true);
        var again = await second.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken);

        again.Should().Be(token);
        (await second.PendAsync(kit.Group, again, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
        alerts.Should().BeEmpty();
        (await second.StatusAsync(kit.Group, token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Pending);
    }

    [Fact]
    public async Task A_token_whose_mirror_pend_was_released_is_dropped_so_the_next_acquisition_takes_a_new_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (claim, _) = Claim(kit, tokens: true);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        (await src.PendAsync("im:other", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "inst", string.Empty)).Should().Be(ClaimCodes.Done);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;

        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);

        (await kit.RawDst.HashExistsAsync(kit.StateKey, StateFields.PendToken)).Should().BeFalse("the released mirror pend is spent with its token");
        (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken)).Should().NotBe(token);
    }

    [Fact]
    public async Task A_release_that_cannot_be_applied_keeps_the_stored_token_until_a_retry_settles_the_mirror()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (claim, _) = Claim(kit, tokens: true);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        (await src.PendAsync("im:other", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "inst", string.Empty)).Should().Be(ClaimCodes.Done);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        var down = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down, skip: 1);
        kit.Cuts.Add(down);

        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);

        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendToken)).ToString().Should().Be(token, "the mirror still holds the pend of this token");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|");

        down.Lift();
        (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken)).Should().Be(token);
        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);
        (await kit.RawDst.HashExistsAsync(kit.StateKey, StateFields.PendToken)).Should().BeFalse("the release is applied now");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("idle|");
    }

    [Fact]
    public async Task A_release_whose_reply_was_lost_after_it_applied_is_settled_by_the_read_back_and_the_token_is_dropped()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (claim, _) = Claim(kit, tokens: true);
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        (await src.PendAsync("im:other", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "inst", string.Empty)).Should().Be(ClaimCodes.Done);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Lost, times: 1, skip: 1));

        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);

        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("idle|");
        (await kit.RawDst.HashExistsAsync(kit.StateKey, StateFields.PendToken)).Should().BeFalse("the Dst shows the mirror idle under the token");
    }

    [Fact]
    public async Task A_crash_after_the_src_pend_applied_leaves_the_mirror_in_place_for_a_fresh_run_whose_attempt_is_never_sent()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        await CrashAfterSrcPendAsync(kit, token);

        var (second, alerts) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        (await second.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken)).Should().Be(token);
        var outcome = await second.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken);

        outcome.Should().Be(ClaimOutcome.Done, "the read-back shows the pend of the attempt that crashed");
        kit.SrcPendCut.Fired.Should().Be(1, "this attempt's own command was never sent");
        alerts.Should().BeEmpty();
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|", "the mirror stays");
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendToken)).ToString().Should().Be(token);
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendUncertain)).ToString().Should().Be("1");
    }

    [Fact]
    public async Task A_mark_that_cannot_be_stored_sends_no_src_pend_and_leaves_the_mirror_pend_for_the_next_attempt()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var failing = new MarkTokens(kit.Tokens) { Fails = true };
        var (claim, alerts) = Claim(kit, custom: failing);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;

        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        alerts.Should().ContainSingle(a => a.Code == "pend_wait_unavailable");
        (await kit.RawSrc.HashGetAllAsync(kit.Placement.Claim(RecordSide.Src).Key)).Should().BeEmpty("no Src pend is sent without a stored mark");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|", "the mirror pend stays");
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendToken)).ToString().Should().Be(token);

        failing.Fails = false;
        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done, "the next attempt handles the mirror pend with the same token");
    }

    [Fact]
    public async Task The_mark_is_stored_before_the_src_pend_exists()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var marks = new MarkTokens(kit.Tokens);
        marks.OnMark = async () => marks.SrcPendExistedAtMark = await kit.RawSrc.HashExistsAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group);
        var (claim, _) = Claim(kit, custom: marks);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;

        (await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        marks.Marks.Should().Be(1);
        marks.SrcPendExistedAtMark.Should().BeFalse();
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendUncertain)).ToString().Should().Be("1", "the mark stays after a pend that succeeded, until TRANSIT clears it");
    }

    [Fact]
    public async Task A_pend_that_succeeded_before_a_failed_transit_is_met_again_by_a_retry_that_never_sends_its_own_and_nothing_is_released()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        (await first.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        // The TRANSIT that would bind the claim fails before it applies: the state keeps the token and the mark.
        var (second, _) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        (await second.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken)).Should().Be(token);
        (await second.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);

        kit.SrcPendCut.Fired.Should().Be(1);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|");
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendToken)).ToString().Should().Be(token);
        (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.PendUncertain)).ToString().Should().Be("1");
    }

    [Fact]
    public async Task A_src_read_back_that_shows_no_pend_keeps_an_earlier_mark_until_the_same_token_can_retry()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        await CrashAfterSrcPendAsync(kit, token);

        // The Src fails over to a replica that never had the unconfirmed pend.
        await kit.RawSrc.HashDeleteAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group);
        var (second, _) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        var outcome = await second.PendAsync(kit.Group, (await second.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!, "inst", null, TestContext.Current.CancellationToken);

        outcome.Should().Be(ClaimOutcome.Failed);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|");
        (await kit.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken)).Should().Be(new AcquisitionToken(token, true));
        (await second.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task An_acquisition_that_loses_its_token_during_read_back_does_not_clean_up()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var ct = TestContext.Current.CancellationToken;
        var (claim, _) = Claim(kit, tokens: true);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, ct))!;
        var successor = MoveScripts.NewNonce();
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        kit.BeforeSrcHashGetAll = () => kit.RawDst.HashSet(kit.StateKey, StateFields.PendToken, successor);

        (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Failed);
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"pend|{token}|inst|");
        (await kit.Tokens.ReadAsync(kit.Group, ct))!.Token.Should().Be(successor);
    }

    [Fact]
    public async Task A_src_that_cannot_be_read_back_keeps_the_mirror_and_raises_claim_pend_uncertain()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (first, _) = Claim(kit, tokens: true);
        var token = (await first.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        await CrashAfterSrcPendAsync(kit, token);
        await kit.RawSrc.HashDeleteAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group);
        var (second, alerts) = Claim(kit, tokens: true);
        kit.SrcPendCut = new TwoServerKit.Cut(RecordSide.Src, "pend", TwoServerKit.CutMode.Down, times: 1);
        kit.BeforeSrcHashGetAll = () => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the read failed", null, CommandStatus.Sent);

        (await second.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Failed);

        alerts.Should().ContainSingle(a => a.Code == "claim_pend_uncertain");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|");
        (await kit.RawDst.HashExistsAsync(kit.StateKey, StateFields.PendToken)).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_spent_mirror_allows_the_acquisition_to_clear_after_any_source_pend_is_fenced(bool sourceUncertain)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var (claim, _) = Claim(kit, tokens: true);
        var token = (await claim.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken))!;
        await kit.RawDst.HashSetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group, $"idle|{token}|inst|");
        var ct = TestContext.Current.CancellationToken;
        if (sourceUncertain)
        {
            await kit.Tokens.MarkSrcUncertainAsync(kit.Group, null, ct);
            (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Refused);
            (await kit.Tokens.ReadAsync(kit.Group, ct)).Should().Be(new AcquisitionToken(token, true));
            kit.Time.Advance(kit.Options.ClaimPendHold);
        }

        (await claim.PendAsync(kit.Group, token, "inst", null, ct)).Should().Be(ClaimOutcome.Refused);

        (await kit.RawDst.HashExistsAsync(kit.StateKey, StateFields.PendToken)).Should().BeFalse();
        (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().Be($"idle|{token}|inst|");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Failover_between_open_and_the_commit_marker_stops_commit_until_the_lost_claim_is_repaired(bool source)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, alerts) = Claim(kit);
        var seeded = await kit.SeedAsync();
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var db = source ? kit.RawSrc : kit.RawDst;
        var key = kit.Placement.Claim(side).Key;
        var field = (source ? "im:" : "imd:") + kit.Group;
        await claim.PendAsync(kit.Group, Token, "inst", null, TestContext.Current.CancellationToken);
        var failOver = true;
        var options = new SequenceOptions(
            BeforeCommit: async ct =>
            {
                if (await claim.OpenAsync(kit.Group, Token, restore: false, null, ct) != ClaimOutcome.Done)
                {
                    return new TransitionResult(TransitionOutcome.BarrierStuck);
                }

                if (failOver)
                {
                    // The promoted replica kept the state and control records but lost the claim.
                    failOver = false;
                    kit.Generations.Change(side);
                    await db.HashDeleteAsync(key, field);
                }

                return null;
            },
            AfterMarker: (proof, ct) => claim.CommitGuardAsync(kit.Group, Token, proof is { } p ? kit.Generations.Shifted(RecordSide.Dst, p) : null, ct));

        var stopped = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching), options);

        stopped.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        alerts.Should().ContainSingle(a => a.Code == "mirror_repair_pending");
        kit.Trace.Should().NotContain("dst:ctlcommit");
        (await db.HashExistsAsync(key, field)).Should().BeFalse();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        (await kit.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);

        (await db.HashGetAsync(key, field)).ToString().Should().Be($"open|{Token}|inst|");
        alerts.Should().ContainSingle(a => a.Code == "mirror_repair_pending", "the repair raised nothing further");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_mirror_restore_keeps_a_later_move_that_opened_and_released_between_its_two_reads()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var ct = TestContext.Current.CancellationToken;
        var srcKey = kit.Placement.Claim(RecordSide.Src).Key;
        var dstKey = kit.Placement.Claim(RecordSide.Dst).Key;
        var later = $"idle|{MoveScripts.NewNonce()}|inst|";
        (await claim.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
        await kit.RawDst.HashDeleteAsync(dstKey, "imd:" + kit.Group);

        // After the first of the two claim reads, this move releases and a later one opens and releases on both servers.
        var reads = 0;
        void Interleave()
        {
            if (++reads == 2)
            {
                kit.RawSrc.HashSet(srcKey, "im:" + kit.Group, later);
                kit.RawDst.HashSet(dstKey, "imd:" + kit.Group, later);
            }
        }

        kit.BeforeSrcHashGetAll = Interleave;
        kit.BeforeDstHashGetAll = Interleave;
        await claim.OpenAsync(kit.Group, Token, false, null, ct);
        kit.BeforeSrcHashGetAll = null;
        kit.BeforeDstHashGetAll = null;

        (await kit.RawDst.HashGetAsync(dstKey, "imd:" + kit.Group)).ToString().Should().Be(later);
    }

    [Fact]
    public async Task A_mirror_first_read_shows_a_later_move_on_the_source_once_it_settled_between_the_reads()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var reader = new InstanceClaimReader(kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities), kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities));
        var srcKey = kit.Placement.Claim(RecordSide.Src).Key;
        var dstKey = kit.Placement.Claim(RecordSide.Dst).Key;
        var later = $"idle|{MoveScripts.NewNonce()}|inst|";
        await kit.RawSrc.HashSetAsync(srcKey, "im:" + kit.Group, $"closed|{Token}|inst|3:S5");
        var reads = 0;
        void Interleave()
        {
            if (++reads == 2)
            {
                kit.RawSrc.HashSet(srcKey, "im:" + kit.Group, later);
                kit.RawDst.HashSet(dstKey, "imd:" + kit.Group, later);
            }
        }

        // The later move settles on both servers after the first of the two reads.
        kit.BeforeSrcHashGetAll = Interleave;
        kit.BeforeDstHashGetAll = Interleave;
        var claims = await reader.ReadAsync(kit.Group, TestContext.Current.CancellationToken, mirrorFirst: true);
        kit.BeforeSrcHashGetAll = null;
        kit.BeforeDstHashGetAll = null;

        claims.Src!.Token.Should().NotBe(Token, "the Src read after the mirror shows the later move");
        claims.Mirror.Should().BeNull();
    }

    [Fact]
    public async Task An_ordinary_open_retry_restores_a_lost_source_from_a_mirror_that_is_still_pending()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var ct = TestContext.Current.CancellationToken;
        (await claim.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        await kit.RawSrc.HashDeleteAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group);

        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);

        (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().Be($"open|{Token}|inst|");
        (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().Be($"open|{Token}|inst|");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_source_restore_over_an_older_idle_needs_the_lease_fence(bool fenced)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (claim, _) = Claim(kit);
        var (restoring, _) = Claim(kit, tokens: true);
        var ct = TestContext.Current.CancellationToken;
        var srcKey = kit.Placement.Claim(RecordSide.Src).Key;
        var older = $"idle|{MoveScripts.NewNonce()}|inst|";
        (await claim.PendAsync(kit.Group, Token, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.OpenAsync(kit.Group, Token, false, null, ct)).Should().Be(ClaimOutcome.Done);
        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.HashSetAsync(srcKey, "im:" + kit.Group, older);
        LeaseFence? fence = null;
        if (fenced)
        {
            fence = new LeaseFence(kit.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
            await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        }

        await restoring.OpenAsync(kit.Group, Token, true, fence, ct);

        (await kit.RawSrc.HashGetAsync(srcKey, "im:" + kit.Group)).ToString().Should().Be(fenced ? $"open|{Token}|inst|" : older);
    }

    // The commit hook as the driver builds it: the claim open, and a result of anything but done is a resumable stop.
    private static Func<CancellationToken, Task<TransitionResult?>> Hook(InstanceMoveClaim claim, TwoServerKit kit, string token) =>
        async ct => await claim.OpenAsync(kit.Group, token, restore: false, null, ct) switch
        {
            ClaimOutcome.Done => null,
            ClaimOutcome.Refused => new TransitionResult(TransitionOutcome.StateChanged, Detail: "claim refused"),
            _ => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim open is not confirmed"),
        };

    // A run that died right after Src PEND leaves the stored mark and the two pending claims.
    private static async Task CrashAfterSrcPendAsync(TwoServerKit kit, string token)
    {
        var ct = TestContext.Current.CancellationToken;
        var source = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var mirror = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var sourceRevision = await source.ReadPendRevisionAsync(ct);
        var mirrorRevision = await mirror.ReadPendRevisionAsync(ct);
        (await mirror.PendMirrorAsync("imd:" + kit.Group, token, "inst", mirrorRevision)).Code.Should().Be(ClaimCodes.Done);
        (await kit.Tokens.MarkSrcUncertainAsync(kit.Group, null, ct)).Should().BeTrue();
        (await source.PendAsync("im:" + kit.Group, token, "inst", string.Empty, sourceRevision)).Should().Be(ClaimCodes.Done);
    }

    private static (InstanceMoveClaim Claim, List<(string Group, string Code, string Detail)> Alerts) Claim(TwoServerKit kit, bool tokens = false, IAcquisitionTokens? custom = null)
    {
        var alerts = new List<(string Group, string Code, string Detail)>();
        var claim = new InstanceMoveClaim(
            kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities),
            kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities),
            kit.Generations,
            kit.Time,
            kit.Options,
            _ => true,
            (g, c, d) => alerts.Add((g, c, d)),
            custom ?? (tokens ? kit.Tokens : null));
        return (claim, alerts);
    }

    private static async Task<ClaimOutcome> TryRouterPendAsync(TwoServerKit kit, InstanceClaimEvidence evidence, bool source, string group, CancellationToken cancellationToken)
    {
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var caps = source ? kit.SrcCapabilities : kit.DstCapabilities;
        var db = source ? kit.RawSrc : kit.RawDst;
        var store = kit.Conns.Claim(side, kit.Placement, caps);
        RedisKey State(string g) => kit.LibraryPrefix + g + ":test-state";
        var fence = new LeaseFence(kit.LibraryPrefix + group + ":test-lease", MoveScripts.NewNonce());
        var token = MoveScripts.NewNonce();
        await db.StringSetAsync(fence.Key, fence.Token);
        await db.HashSetAsync(State(group), StateFields.PendToken, token);
        var tokens = new StateAcquisitionTokens(new MoveScripts(db, true, caps.Version), db, State);
        var claim = new RouterMoveClaim(store, db, tokens, kit.Options, kit.Time, instance: (evidence, side), stateKey: State);
        return await claim.PendAsync(group, token, "rt", fence, cancellationToken);
    }

    // The kit's token store with the mark under the test's control.
    private sealed class MarkTokens(IAcquisitionTokens inner) : IAcquisitionTokens
    {
        public bool Fails { get; set; }

        public int Marks { get; private set; }

        public bool SrcPendExistedAtMark { get; set; }

        public Func<Task>? OnMark { get; set; }

        public Task<AcquisitionToken?> ReadAsync(string group, CancellationToken cancellationToken) => inner.ReadAsync(group, cancellationToken);

        public Task<bool> WriteAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) => inner.WriteAsync(group, token, fence, cancellationToken);

        public async Task<bool> MarkSrcUncertainAsync(string group, LeaseFence? fence, CancellationToken cancellationToken)
        {
            Marks++;
            if (OnMark is { } hook)
            {
                await hook();
            }

            return !Fails && await inner.MarkSrcUncertainAsync(group, fence, cancellationToken);
        }

        public Task<bool> ClearAsync(string group, LeaseFence? fence, CancellationToken cancellationToken) => inner.ClearAsync(group, fence, cancellationToken);

        public Task<bool> ClearOwnedAsync(string group, string token, bool uncertaintyOnly, LeaseFence? fence, CancellationToken cancellationToken) =>
            inner.ClearOwnedAsync(group, token, uncertaintyOnly, fence, cancellationToken);

        public Task<AcquisitionHold> HoldsAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) => inner.HoldsAsync(group, token, fence, cancellationToken);
    }
}
