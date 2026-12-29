using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A Src flush and its Rebuild, a Dst flush and Reassert, a claim that lost its OPEN, a cut in the middle of a transition on each server, and the repair of the mirror from the Src.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceRecoveryTests(TwoServerFixture fixture)
{
    [Theory]
    [InlineData("settled")]
    [InlineData("replacement")]
    [InlineData("unavailable")]
    public async Task Published_S0_repairs_rolled_back_controls_and_compares_the_surviving_open(string delivery)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var group = kit.Group;
        var ct = TestContext.Current.CancellationToken;
        var moved = await rk.MoveToS1Async();
        var oldControl = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var epoch = moved.Ep + 1;
        var token = InstanceRecoveryKit.Token;
        var release = $"{token}:{epoch}:S0";
        var options = new SequenceOptions(Release: release, BeforeDurable: async cancel =>
        {
            (await rk.Steps.CertifyAsync(group, token, epoch, KeyMoveStates.Off, null, cancel)).Should().Be(ClaimOutcome.Done);
            return null;
        });
        (await kit.RunAsync(moved, TwoServerKit.Target(moved, KeyMoveStates.Off, "none"), options)).Outcome.Should().Be(TransitionOutcome.Completed);
        var published = (await kit.ReadStateAsync())!;

        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, oldControl);
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + group, $"idle|{MoveScripts.NewNonce()}|inst|");
        var idle = $"idle|{token}|inst|{epoch}:S0";
        var mirror = delivery == "replacement" ? $"pend|{MoveScripts.NewNonce()}|inst|" : $"open|{token}|inst|{epoch}:S0";
        if (delivery == "replacement")
        {
            kit.BeforeExecAsync = async step =>
            {
                if (step == "dst:claim")
                {
                    kit.BeforeExecAsync = null;
                    await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + group, mirror);
                }
            };
        }
        else if (delivery == "unavailable")
        {
            kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down, times: 1));
        }

        await rk.Upkeep.CheckOnceAsync(group, ct);

        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, StateFields.Id)).ToString().Should().Be(published.Id);
        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, StateFields.Durable)).ToString().Should().Be("1");
        (await kit.ReadStateAsync())!.Release.Should().Be(release);
        (await rk.SrcFieldAsync()).Should().Be(idle);
        (await rk.MirrorFieldAsync()).Should().Be(delivery == "settled" ? idle : mirror);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, ct) is not null).Should().Be(delivery != "settled");

        if (delivery == "unavailable")
        {
            await rk.Upkeep.CheckOnceAsync(group, ct);
            (await rk.MirrorFieldAsync()).Should().Be(idle);
            (await rk.Baselines.ReadDstAsync(TwoServerKit.App, ct)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_half_released_S0_repairs_a_rolled_back_source_control_and_settles_the_mirror(bool mirrorCertified)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var oldControl = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var (published, certificate) = await ReleaseToOffAsync(rk, moved);
        var idle = $"idle|{InstanceRecoveryKit.Token}|inst|{certificate}";

        // The Src released its claim, the mirror is still open, and only the Src control shard rolled back.
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, idle);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, $"open|{InstanceRecoveryKit.Token}|inst|{(mirrorCertified ? certificate : string.Empty)}");
        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, oldControl);

        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, StateFields.Id)).ToString().Should().Be(published.Id);
        (await rk.SrcFieldAsync()).Should().Be(idle);
        (await rk.MirrorFieldAsync()).Should().Be(idle);
    }

    [Theory]
    [InlineData("absent", false)]
    [InlineData("absent", true)]
    [InlineData("unpublished", false)]
    [InlineData("other-token", false)]
    [InlineData("other-epoch", false)]
    [InlineData("certificate-token", false)]
    [InlineData("certificate-epoch", false)]
    [InlineData("acquisition-holds", false)]
    [InlineData("published", false)]
    public async Task A_certified_idle_source_settles_an_open_mirror_only_when_the_durable_state_proves_the_release(string state, bool mirrorCertified)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var (published, certificate) = await ReleaseToOffAsync(rk, moved);

        // The certificate cases leave the published state as it is and give the Src field another token or epoch than it names.
        var token = state == "certificate-token" ? MoveScripts.NewNonce() : InstanceRecoveryKit.Token;
        certificate = state == "certificate-epoch" ? $"{published.Ep + 5}:S0" : certificate;
        var idle = $"idle|{token}|inst|{certificate}";
        var open = $"open|{token}|inst|{(mirrorCertified ? certificate : string.Empty)}";
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, idle);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, open);
        if (state == "unpublished")
        {
            await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        }

        if (state == "acquisition-holds")
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.PendToken, InstanceRecoveryKit.Token);
        }

        // With no state the Dst lost its record but kept the mirror, so upkeep refreshes the claim with none.
        var given = state switch
        {
            "absent" => null,
            "other-token" => published with { Claim = MoveScripts.NewNonce() },
            "other-epoch" => published with { Ep = published.Ep + 1 },
            _ => published,
        };
        await rk.Recovery.RefreshAsync(kit.Group, given, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().Be(state == "published" ? idle : open, "only a published Off state may retire the last live claim");
        rk.Alerts.Any(a => a.Code == "claim_release_unproven").Should().Be(state != "published");
        if (state != "published")
        {
            // Only a state that does not name the certificate needs the operator; the rest is retried by upkeep.
            var retried = state is "unpublished" or "acquisition-holds";
            rk.Alerts.Should().Contain(a => a.Code == "claim_release_unproven" && a.Detail.Contains("operator", StringComparison.Ordinal) == !retried);
        }
    }

    [Fact]
    public async Task A_closed_source_of_an_older_move_does_not_replace_the_mirror_of_the_move_the_state_names()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var later = MoveScripts.NewNonce();
        var mirror = $"idle|{later}|inst|{moved.Ep + 2}:S0";

        // The Src failed over to a replica that still shows the older move; the Dst mirror and the state name the later one.
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, $"closed|{InstanceRecoveryKit.Token}|inst|{moved.Ep}:S5");
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, mirror);
        var state = moved with { State = KeyMoveStates.Off, Direction = "none", Claim = later, Ep = moved.Ep + 2 };

        await rk.Recovery.RefreshAsync(kit.Group, state, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().Be(mirror);
        rk.Alerts.Should().Contain(a => a.Code == "claim_conflict");
    }

    [Theory]
    [InlineData("absent", true)]
    [InlineData("off", true)]
    [InlineData("done", true)]
    [InlineData("absent", false)]
    [InlineData("done", false)]
    [InlineData("other", true)]
    public async Task A_certified_closed_source_with_no_mirror_that_no_state_names_is_settled_history(string shown, bool certified)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var src = $"closed|{InstanceRecoveryKit.Token}|inst|{(certified ? $"{moved.Ep}:S5" : string.Empty)}";

        // An operator dropped the mirror of a finished move; its state is lost, names no claim, or names another move.
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, src);
        await kit.RawDst.HashDeleteAsync(rk.DstClaimKey, "imd:" + kit.Group);
        var state = shown switch
        {
            "absent" => null,
            "off" => moved with { State = KeyMoveStates.Off, Direction = "none", Claim = string.Empty },
            "other" => moved with { State = KeyMoveStates.Off, Direction = "none", Claim = MoveScripts.NewNonce() },
            _ => moved with { State = KeyMoveStates.Done, Claim = string.Empty },
        };

        await rk.Recovery.RefreshAsync(kit.Group, state, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, state, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().Be(src);
        (await rk.MirrorFieldAsync()).Should().BeNull();
        rk.Alerts.Any(a => a.Code == "claim_conflict").Should().Be(!certified || shown == "other", "a closed source with no certificate, or one a state of another move contradicts, is a conflict");
    }

    [Theory]
    [InlineData("unswept")]
    [InlineData("swept")]
    [InlineData("other-token")]
    [InlineData("other-epoch")]
    public async Task A_closed_source_closes_a_live_mirror_only_once_the_done_state_of_its_certificate_is_swept(string state)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var swept = state == "swept";
        var done = moved with { State = KeyMoveStates.Done, Swept = state == "unswept" ? string.Empty : moved.Id };
        done = state switch
        {
            "other-token" => done with { Claim = "another-move-token" },
            "other-epoch" => done with { Ep = moved.Ep + 1 },
            _ => done,
        };
        var closed = $"closed|{InstanceRecoveryKit.Token}|inst|{moved.Ep}:S5";
        var open = $"open|{InstanceRecoveryKit.Token}|inst|";
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, closed);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, open);

        await rk.Recovery.RefreshAsync(kit.Group, done, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().Be(swept ? closed : open);
        rk.Alerts.Any(a => a.Code == "claim_release_unproven").Should().Be(!swept);
    }

    [Fact]
    public async Task A_release_proof_that_cannot_be_read_reports_the_claim_unreadable_and_leaves_the_mirror()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var (published, certificate) = await ReleaseToOffAsync(rk, moved);
        var open = $"open|{InstanceRecoveryKit.Token}|inst|";
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, $"idle|{InstanceRecoveryKit.Token}|inst|{certificate}");
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, open);
        var alerts = new List<string>();
        var unreadable = new ClaimReleaseEvidence(rk.Records, (_, _) => Task.FromException<StateRecord?>(
            new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the state read failed", null, CommandStatus.Sent)));
        var recovery = new InstanceClaimRecovery(
            rk.Steps, rk.Mirror, rk.Reader, unreadable, kit.Options, rk.Time, (_, code, _) => alerts.Add(code), rk.Baselines, TwoServerKit.App, rk.Tokens, kit.Generations, rk.Tokens);

        await recovery.RefreshAsync(kit.Group, published, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().Be(open);
        alerts.Should().Contain("claim_unreadable").And.NotContain("claim_release_unproven");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    public async Task A_mirror_repair_never_puts_an_older_close_over_a_later_move_that_settles_during_its_reads(int at)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var done = moved with { State = KeyMoveStates.Done, Swept = moved.Id };
        var later = $"idle|{MoveScripts.NewNonce()}|inst|";
        var closed = $"closed|{InstanceRecoveryKit.Token}|inst|{done.Ep}:S5";
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, closed);
        await kit.RawDst.HashDeleteAsync(rk.DstClaimKey, "imd:" + kit.Group);
        var claimReads = 0;

        // The later move settles on both instances before one of the claim reads, at every position the upkeep pass has.
        kit.BeforeHashGetAllOf = (_, key) =>
        {
            if ((key == rk.SrcClaimKey || key == rk.DstClaimKey) && ++claimReads == at)
            {
                kit.RawSrc.HashSet(rk.SrcClaimKey, "im:" + kit.Group, later);
                kit.RawDst.HashSet(rk.DstClaimKey, "imd:" + kit.Group, later);
            }
        };

        await rk.Recovery.RefreshAsync(kit.Group, done, TestContext.Current.CancellationToken);
        kit.BeforeHashGetAllOf = null;

        var mirror = await rk.MirrorFieldAsync();
        if (claimReads >= at)
        {
            mirror.Should().NotBe(closed, "the mirror of the later move is its only evidence once the source shows it");
        }
        else
        {
            mirror.Should().Be(closed, "with no later move the lost mirror is repaired");
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_swept_done_claim_recovers_source_closed_from_the_exact_mirror(bool swept)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var moved = await rk.MoveToS1Async();
        var token = InstanceRecoveryKit.Token;
        var done = moved with { State = KeyMoveStates.Done, Swept = swept ? moved.Id : string.Empty };
        var old = $"idle|{MoveScripts.NewNonce()}|inst|";
        var closed = $"closed|{token}|inst|{done.Ep}:S5";
        var fence = new LeaseFence(kit.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        rk.Fence = _ => fence;
        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, old);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, closed);

        await rk.Recovery.RefreshAsync(kit.Group, done, ct);

        (await rk.SrcFieldAsync()).Should().Be(swept ? closed : old);
        (await rk.MirrorFieldAsync()).Should().Be(closed);
        rk.Alerts.Any(a => a.Code == "claim_restore_failed").Should().Be(!swept);
    }

    [Fact]
    public async Task A_closed_source_repairs_a_mirror_that_rolled_back_to_an_older_idle()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var moved = await rk.MoveToS1Async();
        var done = moved with { State = KeyMoveStates.Done, Swept = moved.Id };
        var closed = $"closed|{InstanceRecoveryKit.Token}|inst|{done.Ep}:S5";
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, closed);
        kit.Generations.Change(RecordSide.Dst);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, $"idle|{MoveScripts.NewNonce()}|inst|");

        await rk.Recovery.RefreshAsync(kit.Group, done, ct);

        (await rk.SrcFieldAsync()).Should().Be(closed);
        (await rk.MirrorFieldAsync()).Should().Be(closed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task The_driver_reconciles_the_surviving_open_before_abandoning_X1(bool olderIdle, bool leaseLost)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var group = kit.Group;
        var ct = TestContext.Current.CancellationToken;
        var initial = await kit.SeedAsync();
        var token = InstanceRecoveryKit.Token;
        var fence = new LeaseFence(kit.Placement.Lead(group).Key, MoveScripts.NewNonce());
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        (await rk.SeedPendAsync(group, token, "inst", fence, ct)).Should().Be(ClaimOutcome.Done);
        var sequence = new SequenceOptions(Fence: fence, HoldsLease: () => true, BeforeCommit: async cancel =>
        {
            (await rk.Steps.OpenAsync(group, token, false, fence, cancel)).Should().Be(ClaimOutcome.Done);
            return new TransitionResult(TransitionOutcome.BarrierStuck);
        });
        var target = TwoServerKit.Target(initial) with { Claim = token, Move = "inst", Clear = [StateFields.PendToken, StateFields.PendUncertain] };
        (await kit.RunAsync(initial, target, sequence)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().BeEmpty();

        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.HashDeleteAsync(rk.SrcClaimKey, "im:" + group);
        if (olderIdle)
        {
            await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + group, $"idle|{MoveScripts.NewNonce()}|inst|");
        }

        if (leaseLost)
        {
            await kit.RawDst.StringSetAsync(fence.Key, MoveScripts.NewNonce());
        }

        var driver = AbandonDriver(rk, fence);
        var step = (await driver.StepAsync(group, ct))!;

        step.Plan.Kind.Should().Be(StepKind.Abandon);
        if (leaseLost)
        {
            step.Result.Should().BeNull();
            (await rk.SrcFieldAsync()).Should().BeNull();
            (await rk.MirrorFieldAsync()).Should().Be($"open|{token}|inst|");
            return;
        }

        step.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        var after = (await kit.ReadStateAsync())!;
        after.Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off && s.Durable && s.Claim == token);
        after.Release.Should().Be($"{token}:{after.Ep}:S0");
        (await rk.SrcFieldAsync()).Should().Be($"idle|{token}|inst|{after.Ep}:S0");
        (await rk.MirrorFieldAsync()).Should().Be(await rk.SrcFieldAsync());
    }

    [Theory]
    [InlineData(ClaimGrammar.Idle, false, false)]
    [InlineData(ClaimGrammar.Pending, false, false)]
    [InlineData(ClaimGrammar.Open, false, false)]
    [InlineData(ClaimGrammar.Idle, true, false)]
    [InlineData(ClaimGrammar.Idle, false, true)]
    public async Task Recovery_restores_the_durable_instance_claim_over_an_older_idle_only(string survivingStatus, bool competingPeer, bool leaseLost)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var initial = await kit.SeedAsync();
        var previous = MoveScripts.NewNonce();
        const string Current = InstanceRecoveryKit.Token;
        (await rk.SeedPendAsync(kit.Group, previous, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await rk.Steps.ReleaseIdleAsync(kit.Group, previous, null, ct)).Should().Be(ClaimOutcome.Done);
        var oldIdle = await rk.SrcFieldAsync();
        oldIdle.Should().Be($"idle|{previous}|inst|");
        (await rk.SeedPendAsync(kit.Group, Current, "inst", null, ct)).Should().Be(ClaimOutcome.Done);
        (await rk.Steps.OpenAsync(kit.Group, Current, false, null, ct)).Should().Be(ClaimOutcome.Done);
        var target = TwoServerKit.Target(initial) with { Claim = Current, Move = "inst" };
        (await kit.RunAsync(initial, target)).Outcome.Should().Be(TransitionOutcome.Completed);
        var moved = (await kit.ReadStateAsync())!;

        kit.Generations.Change(RecordSide.Src);
        var surviving = survivingStatus == ClaimGrammar.Idle ? oldIdle : $"{survivingStatus}|{previous}|inst|";
        var mirror = competingPeer ? $"open|{previous}|inst|" : $"open|{Current}|inst|";
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, mirror);
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, surviving);
        var fence = new LeaseFence(kit.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
        await kit.RawDst.StringSetAsync(fence.Key, leaseLost ? MoveScripts.NewNonce() : fence.Token);
        rk.Fence = _ => fence;
        await rk.Recovery.RefreshAsync(kit.Group, moved, ct);

        var restored = survivingStatus == ClaimGrammar.Idle && !competingPeer && !leaseLost;
        (await rk.SrcFieldAsync()).Should().Be(restored ? $"open|{Current}|inst|" : surviving);
        (await rk.MirrorFieldAsync()).Should().Be(mirror);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Published_S0_releases_a_known_survivor_but_waits_for_an_unreadable_peer(bool sourcePeer, bool unreadable)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var moved = await rk.MoveToS1Async();
        var epoch = moved.Ep + 1;
        var release = $"{InstanceRecoveryKit.Token}:{epoch}:S0";
        var sequence = new SequenceOptions(Release: release, BeforeDurable: async token =>
        {
            (await rk.Steps.CertifyAsync(kit.Group, InstanceRecoveryKit.Token, epoch, KeyMoveStates.Off, null, token)).Should().Be(ClaimOutcome.Done);
            return null;
        });
        (await kit.RunAsync(moved, TwoServerKit.Target(moved, KeyMoveStates.Off, "none"), sequence)).Outcome.Should().Be(TransitionOutcome.Completed);
        var terminal = await kit.ReadStateAsync();
        Func<Task<string?>> surviving = sourcePeer ? rk.MirrorFieldAsync : rk.SrcFieldAsync;
        if (unreadable)
        {
            static void Cut() => throw new TimeoutException("claim peer unavailable");
            kit.BeforeSrcHashGetAll = sourcePeer ? Cut : null;
            kit.BeforeDstHashGetAll = sourcePeer ? null : Cut;
        }
        else if (sourcePeer)
        {
            await kit.RawSrc.HashDeleteAsync(rk.SrcClaimKey, "im:" + kit.Group);
        }
        else
        {
            await kit.RawDst.HashDeleteAsync(rk.DstClaimKey, "imd:" + kit.Group);
        }

        if (unreadable)
        {
            await rk.Recovery.RefreshAsync(kit.Group, terminal, ct);
            (await surviving()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|{epoch}:S0");
            kit.BeforeSrcHashGetAll = null;
            kit.BeforeDstHashGetAll = null;
            await rk.Recovery.RefreshAsync(kit.Group, terminal, ct);
            (await rk.SrcFieldAsync()).Should().StartWith("idle|");
            (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
            return;
        }

        await AssertReleaseFencesMissingClaimAsync(rk, terminal!, sourcePeer, surviving, ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_published_release_settles_mixed_claims_and_retries_a_failed_baseline_delete(bool deleteFails)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var moved = await rk.MoveToS1Async();
        var epoch = moved.Ep + 1;
        var token = InstanceRecoveryKit.Token;
        var sequence = new SequenceOptions(Release: $"{token}:{epoch}:S0", BeforeDurable: async cancel =>
        {
            (await rk.Steps.CertifyAsync(kit.Group, token, epoch, KeyMoveStates.Off, null, cancel)).Should().Be(ClaimOutcome.Done);
            return null;
        });
        (await kit.RunAsync(moved, TwoServerKit.Target(moved, KeyMoveStates.Off, "none"), sequence)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await rk.Steps.ReleaseIdleAsync(kit.Group, token, null, ct)).Should().Be(ClaimOutcome.Done);
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, $"pend|{token}|inst|");
        kit.Generations.Change(RecordSide.Src);
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, ct))!.Value;
        await rk.SeedBaselineAsync("dst", new AdmissionBaseline(generation, token));
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(generation, token));
        var deletes = 0;
        var baselines = InterceptingProxy.Wrap<IAdmissionBaselines>(rk.Baselines, (method, _) =>
            method.Name == nameof(IAdmissionBaselines.ClearAsync) && ++deletes == 1 && deleteFails
                ? Task.FromException(new TimeoutException("baseline delete was interrupted"))
                : InterceptingProxy.Proceed);
        var steps = new AdmissionRecordingClaim(rk.Claim, TwoServerKit.App, kit.Generations, baselines, _ => rk.SrcClaim.ReadAsync(), (g, c, d) => rk.Alerts.Add((g, c, d)));
        var recovery = new InstanceClaimRecovery(steps, rk.Mirror, rk.Reader, new ClaimReleaseEvidence(rk.Records, rk.Store.ReadAsync), kit.Options, rk.Time);
        var off = await kit.ReadStateAsync();

        await recovery.RefreshAsync(kit.Group, off, ct);

        (await rk.SrcFieldAsync()).Should().Be($"idle|{token}|inst|");
        (await rk.MirrorFieldAsync()).Should().Be($"idle|{token}|inst|{epoch}:S0");
        if (deleteFails)
        {
            (await baselines.ReadDstAsync(TwoServerKit.App, ct))!.Token.Should().Be(token);
            (await baselines.ReadSrcAsync(TwoServerKit.App, ct))!.Token.Should().Be(token);
            rk.Alerts.Should().ContainSingle(a => a.Code == KeyMoveGateIds.BaselineUnavailable);
            var writes = kit.Trace.Count;

            await recovery.RefreshAsync(kit.Group, off, ct);

            deletes.Should().Be(2);
            kit.Trace.Should().HaveCount(writes, "the already settled pair only needs to be read back");
        }

        (await baselines.ReadDstAsync(TwoServerKit.App, ct)).Should().BeNull();
        (await baselines.ReadSrcAsync(TwoServerKit.App, ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_pending_source_without_current_state_is_settled_or_reports_an_open_mirror(bool mirrorOpen)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var token = InstanceRecoveryKit.Token;
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, $"pend|{token}|inst|");
        if (mirrorOpen)
        {
            await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, $"open|{token}|inst|");
        }

        await rk.Recovery.RefreshAsync(kit.Group, null, ct);
        kit.Time.Advance(kit.Options.ClaimPendHold);
        await rk.Recovery.RefreshAsync(kit.Group, null, ct);

        if (mirrorOpen)
        {
            rk.Alerts.Should().Contain(alert => alert.Code == "claim_orphan");
        }
        else
        {
            (await rk.SrcFieldAsync()).Should().Be($"idle|{token}|inst|");
            (await rk.MirrorFieldAsync()).Should().Be($"idle|{token}|inst|");
        }
    }

    [Fact]
    public async Task A_surviving_source_pend_can_be_abandoned_and_released_when_the_mirror_is_missing()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, ct);
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        var pendingTarget = TwoServerKit.Target(seeded) with { Claim = InstanceRecoveryKit.Token, Move = "inst" };
        (await kit.RunAsync(seeded, pendingTarget)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        cut.Lift();
        await kit.RawDst.HashDeleteAsync(rk.DstClaimKey, "imd:" + kit.Group);

        (await rk.Claim.StatusAsync(kit.Group, InstanceRecoveryKit.Token, ct)).Should().Be(ClaimStatus.Pending);
        (await kit.Sequence.AbandonAsync(kit.Group, false, 3, null, ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        await rk.Recovery.RefreshAsync(kit.Group, await kit.ReadStateAsync(), ct);
        (await rk.SrcFieldAsync()).Should().StartWith("idle|");
    }

    [Fact]
    public async Task A_mixed_pending_and_open_claim_refuses_abandon_with_a_readable_alert()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var ct = TestContext.Current.CancellationToken;
        await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, ct);
        await rk.DstClaim.OpenAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, "inst", restore: false);

        (await rk.Claim.StatusAsync(kit.Group, InstanceRecoveryKit.Token, ct)).Should().Be(ClaimStatus.Mixed);
        rk.Alerts.Should().Contain(alert => alert.Code == "claim_status_mixed");
        (await rk.SrcFieldAsync()).Should().StartWith("pend|");
        (await rk.MirrorFieldAsync()).Should().StartWith("open|");
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_refuses_two_different_identities_at_the_same_epoch(bool source)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await rk.MoveToS1Async();
        var (db, key) = source ? (kit.RawSrc, kit.SrcRecord) : (kit.RawDst, kit.DstRecord);
        await db.HashSetAsync(key, StateFields.Id, MoveScripts.NewNonce());
        kit.Trace.Clear();

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        (await kit.ReadStateAsync())!.Identity.Should().Be(state.Identity);
        kit.Trace.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_recovers_from_evidence_on_either_instance_alone(bool source)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await rk.MoveToS1Async();
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var (missingDb, missingKey) = source ? (kit.RawDst, kit.DstRecord) : (kit.RawSrc, kit.SrcRecord);
        await missingDb.KeyDeleteAsync(missingKey);

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var rebuilt = (await kit.ReadStateAsync())!;
        rebuilt.Ep.Should().Be(state.Ep + 1);
        rebuilt.State.Should().Be(state.State);
        rebuilt.Caches.Should().Be(state.Caches);
        rebuilt.HoldOp.Should().Be("reassert");
        (await kit.RecordAsync(RecordSide.Src)).Should().Contain(StateFields.Id, rebuilt.Id);
        (await kit.RecordAsync(RecordSide.Dst)).Should().Contain(StateFields.Id, rebuilt.Id);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Reassert_checks_the_committed_epoch_and_ignores_conflicts_below_it(bool source, bool highestCommitted)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await rk.MoveToS1Async();
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var src = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var dst = await kit.RawDst.HashGetAllAsync(kit.DstRecord);
        var conflicting = source ? src : dst;
        var idIndex = Array.FindIndex(conflicting, entry => entry.Name == StateFields.Id);
        conflicting[idIndex] = new HashEntry(StateFields.Id, MoveScripts.NewNonce());
        // The scanned slot identities must be the same ones the controller can compare on each primary.
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, src);
        await kit.RawDst.HashSetAsync(kit.DstRecord, dst);
        var highest = new HashEntry[]
        {
            new(StateFields.Ep, state.Ep + 1), new(StateFields.Id, "highest"), new(StateFields.State, state.State),
            new(StateFields.Direction, state.Direction), new(StateFields.RecordNPop, state.NPop),
            new(StateFields.Durable, highestCommitted ? "1" : "0"), new("c:c1", "OPEN:highest"),
        };
        var dstNames = new MoveKeyNames(string.Empty, kit.LibraryPrefix, cluster: true);
        var conflictingSlot = dstNames.Control(kit.Group, 0);
        var highestSlot = dstNames.Control(kit.Group, 1);
        var dstView = InterceptingProxy.Wrap(kit.RawDst, (_, args) =>
        {
            var key = (RedisKey)args[0]!;
            if (key == conflictingSlot)
            {
                return Task.FromResult(dst);
            }

            return Task.FromResult(key == highestSlot ? highest : []);
        });
        var srcView = InterceptingProxy.Wrap(kit.RawSrc, (_, _) => Task.FromResult(src));
        var records = new InstanceRecordReader(new ControlRecordReader(srcView, kit.Placement.Names(RecordSide.Src)), new ControlRecordReader(dstView, dstNames));
        var recovery = new StateRecovery(rk.Store, rk.StateReader, records, kit.Sequence, kit.Time);
        kit.Trace.Clear();

        var result = await recovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        if (highestCommitted)
        {
            result.Outcome.Should().Be(RecoveryOutcome.Done);
            result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
            (await kit.ReadStateAsync())!.Ep.Should().Be(state.Ep + 2);
        }
        else
        {
            result.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
            kit.Trace.Should().BeEmpty();
        }
    }

    // The mirror may hold a claim of its own, so a destination that did not answer is not taken for one that holds none.
    [Fact]
    public async Task A_rebuild_whose_mirror_claim_cannot_be_read_writes_nothing()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var gone = InterceptingProxy.Wrap(kit.RawDst, (method, _) => method.Name == nameof(IDatabase.HashGetAllAsync)
            ? Task.FromException<HashEntry[]>(new RedisException("gone"))
            : InterceptingProxy.Proceed);
        var reader = new InstanceClaimReader(rk.SrcClaim, new ClaimStore(gone, rk.DstClaim.Key, true, kit.DstCapabilities.Version));
        var recovery = new StateRecovery(rk.Store, rk.StateReader, rk.Records, kit.Sequence, kit.Time, reader, rk.Recovery, kit.AllowedRecords);

        var result = await recovery.RebuildAsync(kit.Group, new StateRebuild(MoveScripts.NewNonce(), "operator", "lost", 0), new SequenceOptions(), TestContext.Current.CancellationToken);

        result.Should().Be((KeyMoveRebuildResult.Refused, KeyMoveNode.RedisUnavailable));
        (await kit.RawDst.KeyExistsAsync(kit.StateKey)).Should().BeFalse();
    }

    // A failover took the state and the lease after the write, and the records it wrote are still there.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_rebuilt_state_lost_again_after_its_write_applied_is_unknown(bool leaseLost)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var rebuild = new StateRebuild(MoveScripts.NewNonce(), "operator", "lost", 0);
        var written = false;
        var failover = new SequenceOptions(BeforeCommit: async _ =>
        {
            written = await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.Id) == rebuild.Id;
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
            return leaseLost ? new TransitionResult(TransitionOutcome.LeaseLost) : null;
        });

        var result = await rk.StateRecovery.RebuildAsync(kit.Group, rebuild, failover, TestContext.Current.CancellationToken);

        result.Should().Be((KeyMoveRebuildResult.Unknown, null));
        written.Should().BeTrue();
        (await kit.RawDst.KeyExistsAsync(kit.StateKey)).Should().BeFalse();
    }

    [Fact]
    public async Task Reassert_refuses_evidence_that_moves_on_every_read()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await rk.MoveToS1Async();
        var attempts = 0;
        kit.BeforeSrcHashGetAll = () =>
        {
            attempts++;
            kit.Views.Changes.Observe(RecordSide.Src);
        };
        var records = new InstanceRecordReader(
            new ControlRecordReader(kit.SrcDb, kit.Placement.Names(RecordSide.Src)),
            new ControlRecordReader(kit.DstDb, kit.Placement.Names(RecordSide.Dst)),
            kit.Views.Changes);
        var recovery = new StateRecovery(rk.Store, rk.StateReader, records, kit.Sequence, kit.Time);
        kit.Trace.Clear();

        var result = await recovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.StateChanged);
        attempts.Should().Be(InstanceRecordReader.Attempts);
        kit.Trace.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Identity.Should().Be(state.Identity);
    }

    [Theory]
    [InlineData("Src")]
    [InlineData("Dst")]
    public async Task A_committed_state_with_an_uncommitted_record_on_either_instance_needs_rebuild(string side)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await rk.MoveToS1Async();
        var (db, key) = side == "Src" ? (kit.RawSrc, kit.SrcRecord) : (kit.RawDst, kit.DstRecord);
        await db.HashSetAsync(key, StateFields.Durable, "0");

        var (verdict, _) = await rk.Upkeep.CheckAsync(kit.Group, state, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.Rebuild);
    }

    [Fact]
    public async Task A_src_flush_raises_src_records_missing_rebuilds_the_record_at_once_and_restores_the_claim_from_ct()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawSrc.KeyDeleteAsync(rk.SrcClaimKey);
        (await rk.Upkeep.CheckAsync(kit.Group, moved, TestContext.Current.CancellationToken)).Should().Be((UpkeepVerdict.Rebuild, true));

        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().Contain(("src_records_missing", kit.Group));
        var rebuilt = (await kit.ReadStateAsync())!;
        rebuilt.Ep.Should().Be(moved.Ep + 1);
        rebuilt.State.Should().Be(KeyMoveStates.Preparing);
        rebuilt.Durable.Should().BeTrue();
        (await kit.RecordAsync(RecordSide.Src)).Should().Contain("ep", rebuilt.Ep.ToString(System.Globalization.CultureInfo.InvariantCulture)).And.Contain("dur", "1");
        (await rk.SrcFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|", "OPEN with restore from ct");
        (await rk.MirrorFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|");
    }

    [Fact]
    public async Task A_claim_that_lost_its_open_is_restored_from_ct_and_a_healthy_group_is_left_alone()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);
        (await kit.ReadStateAsync())!.Ep.Should().Be(moved.Ep, "nothing to repair");

        await kit.RawSrc.HashDeleteAsync(rk.SrcClaimKey, "im:" + kit.Group);
        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|");
        (await kit.ReadStateAsync())!.Ep.Should().Be(moved.Ep);
    }

    [Fact]
    public async Task A_dst_flush_is_reasserted_from_the_src_records_with_the_claim_fields_of_the_src_and_the_mirror_rewritten()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await rk.FlushStateAsync();

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        state.Ep.Should().BeGreaterThan(moved.Ep);
        state.State.Should().Be(KeyMoveStates.Preparing);
        state.Claim.Should().Be(InstanceRecoveryKit.Token, "ct comes from the Src claim");
        state.Move.Should().Be(InstanceMoveClaim.Descriptor);
        (await kit.RecordAsync(RecordSide.Dst))["ep"].Should().Be(state.Ep.ToString(System.Globalization.CultureInfo.InvariantCulture));
        (await rk.MirrorFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|");
    }

    [Theory]
    [InlineData("Src")]
    [InlineData("Dst")]
    public async Task A_cut_in_the_middle_of_the_commit_on_either_server_is_reasserted_from_the_records_that_survived(string side)
    {
        var cutSide = Enum.Parse<RecordSide>(side);
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, null, CancellationToken.None);
        await rk.Steps.OpenAsync(kit.Group, InstanceRecoveryKit.Token, false, null, CancellationToken.None);
        kit.Cuts.Add(new TwoServerKit.Cut(cutSide, "CTLCOMMIT", TwoServerKit.CutMode.Down));
        var stuck = await kit.RunAsync(seeded, TwoServerKit.Target(seeded) with { Claim = InstanceRecoveryKit.Token, Move = InstanceMoveClaim.Descriptor });
        stuck.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var cutEp = (await kit.ReadStateAsync())!.Ep;
        await rk.FlushStateAsync();
        kit.Cuts.Clear();

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;

        state.State.Should().Be(cutSide == RecordSide.Src ? KeyMoveStates.Off : KeyMoveStates.Preparing);
        state.Ep.Should().BeGreaterThan(cutEp);
    }

    [Fact]
    public async Task Reassert_takes_the_highest_ep_across_both_servers_and_the_new_ep_is_above_both()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var higher = moved.Ep + 40;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, "ep", higher);
        await rk.FlushStateAsync();
        await kit.RawDst.HashSetAsync(kit.DstRecord, [new HashEntry("ep", moved.Ep), new HashEntry("id", moved.Id), new HashEntry("st", KeyMoveStates.Preparing), new HashEntry("dir", "fwd"), new HashEntry("dur", "1"), new HashEntry("np", "0"), new HashEntry("c:c1", "n")]);

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
        (await kit.ReadStateAsync())!.Ep.Should().Be(higher + 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_mirror_is_repaired_from_the_src_field_and_a_mirror_that_is_ahead_is_never_copied_to_the_src(bool olderIdle)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        if (olderIdle)
        {
            kit.Generations.Change(RecordSide.Dst);
            await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, $"idle|{MoveScripts.NewNonce()}|inst|");
        }
        else
        {
            await kit.RawDst.KeyDeleteAsync(rk.DstClaimKey);
        }

        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|", "OPEN restore copies the Src field");

        var ahead = $"closed|{InstanceRecoveryKit.Token}|inst|{moved.Ep}:S5";
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + kit.Group, ahead);

        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|", "a mirror cert is evidence, never copied to the Src");
        (await rk.MirrorFieldAsync()).Should().Be(ahead);
        rk.Alerts.Should().Contain(a => a.Code == "claim_mirror_ahead");
    }

    [Fact]
    public async Task An_off_certificate_requires_a_durable_state_of_the_same_identity_and_the_matching_release()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();
        await rk.SrcClaim.CertifyAsync("im:" + kit.Group, InstanceRecoveryKit.Token, moved.Ep, swept: false);
        await rk.DstClaim.CertifyAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, moved.Ep, swept: false);

        // The certificate is written before DURABLE: the state still shows preparing, so the claim is not released.
        await rk.Recovery.RefreshAsync(kit.Group, moved, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("open|");
        rk.Alerts.Should().Contain(a => a.Code == "claim_cert_unpublished" && a.Detail == "the claim carries an off certificate and the state does not show that identity as DURABLE with the matching rel; it is not released");

        // A durable off state of another identity, or with no rel, does not publish it either.
        var published = moved with { State = KeyMoveStates.Off, Direction = "none", Durable = true, Release = $"{InstanceRecoveryKit.Token}:{moved.Ep}:S0" };
        await rk.Recovery.RefreshAsync(kit.Group, published with { Ep = moved.Ep + 1 }, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, published with { Release = string.Empty }, TestContext.Current.CancellationToken);
        (await rk.SrcFieldAsync()).Should().StartWith("open|");

        await rk.Recovery.RefreshAsync(kit.Group, published, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("idle|");
        (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
    }

    [Fact]
    public async Task A_done_certificate_requires_a_done_state_and_reports_a_readable_alert()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var moved = await rk.MoveToS1Async();
        await rk.SrcClaim.CertifyAsync("im:" + rk.Kit.Group, InstanceRecoveryKit.Token, moved.Ep, swept: true);
        await rk.DstClaim.CertifyAsync("imd:" + rk.Kit.Group, InstanceRecoveryKit.Token, moved.Ep, swept: true);

        await rk.Recovery.RefreshAsync(rk.Kit.Group, moved, TestContext.Current.CancellationToken);

        rk.Alerts.Should().Contain(a => a.Code == "claim_orphan" && a.Detail == "the done certificate lacks matching durable done sweep evidence");
        (await rk.SrcFieldAsync()).Should().StartWith("open|");

        var done = moved with { State = KeyMoveStates.Done, Swept = moved.Id };
        foreach (var unproven in new[]
        {
            done with { Durable = false },
            done with { Swept = string.Empty },
            done with { Claim = string.Empty },
            done with { Ep = done.Ep + 1 },
        })
        {
            await rk.Recovery.RefreshAsync(rk.Kit.Group, unproven, TestContext.Current.CancellationToken);
            (await rk.SrcFieldAsync()).Should().StartWith("open|");
            (await rk.MirrorFieldAsync()).Should().StartWith("open|");
        }

        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down, skip: 1);
        rk.Kit.Cuts.Add(cut);
        await rk.Recovery.RefreshAsync(rk.Kit.Group, done, TestContext.Current.CancellationToken);
        (await rk.SrcFieldAsync()).Should().Be($"closed|{InstanceRecoveryKit.Token}|inst|{done.Ep}:S5");
        (await rk.MirrorFieldAsync()).Should().StartWith("open|");
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();
        cut.Lift();
        await rk.Recovery.RefreshAsync(rk.Kit.Group, done, TestContext.Current.CancellationToken);
        (await rk.MirrorFieldAsync()).Should().Be(await rk.SrcFieldAsync());
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
    }

    [Fact]
    public async Task An_open_field_with_no_certificate_is_certified_from_a_state_at_s0_and_an_orphan_with_no_state_is_reported()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, null, CancellationToken.None);
        await rk.Steps.OpenAsync(kit.Group, InstanceRecoveryKit.Token, false, null, CancellationToken.None);

        await rk.Recovery.RefreshAsync(kit.Group, null, TestContext.Current.CancellationToken);
        rk.Alerts.Should().Contain(a => a.Code == "claim_orphan");
        (await rk.SrcFieldAsync()).Should().StartWith("open|");

        await rk.Recovery.RefreshAsync(kit.Group, seeded with { Claim = InstanceRecoveryKit.Token }, TestContext.Current.CancellationToken);
        (await rk.SrcFieldAsync()).Should().StartWith("open|");
        await rk.Recovery.RefreshAsync(kit.Group, seeded with { Claim = InstanceRecoveryKit.Token, Release = $"{InstanceRecoveryKit.Token}:{seeded.Ep}:S0" }, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("idle|").And.Contain($":S0");
        (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
    }

    [Fact]
    public async Task Recovery_mirrors_an_abandoned_pending_claim_after_only_the_source_released_it()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var group = rk.Kit.Group;
        var seeded = await rk.Kit.SeedAsync();
        await rk.SeedPendAsync(group, InstanceRecoveryKit.Token, "inst", null, ct);
        var transitionCut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        rk.Kit.Cuts.Add(transitionCut);
        var target = TwoServerKit.Target(seeded) with { Claim = InstanceRecoveryKit.Token, Move = "inst" };
        (await rk.Kit.RunAsync(seeded, target)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        transitionCut.Lift();
        (await rk.Kit.Sequence.AbandonAsync(group, advertAcknowledges: true, 3, null, ct)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await rk.SrcFieldAsync()).Should().StartWith("pend|");
        (await rk.MirrorFieldAsync()).Should().StartWith("pend|");

        (await rk.Kit.Sequence.AbandonAsync(group, advertAcknowledges: false, 3, null, ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down, times: 1);
        rk.Kit.Cuts.Add(cut);

        (await rk.Steps.ReleaseIdleAsync(group, InstanceRecoveryKit.Token, null, ct)).Should().Be(ClaimOutcome.Failed);
        (await rk.SrcFieldAsync()).Should().StartWith("idle|");
        (await rk.MirrorFieldAsync()).Should().StartWith("pend|");

        await rk.Recovery.RefreshAsync(group, await rk.Kit.ReadStateAsync(), ct);
        (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
        (await rk.SeedPendAsync(group, MoveScripts.NewNonce(), "inst", null, ct)).Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task A_pend_the_state_does_not_show_is_released_only_after_the_pend_hold()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, null, CancellationToken.None);

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.SrcFieldAsync()).Should().StartWith("pend|");

        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromSeconds(1));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("idle|");
    }

    [Fact]
    public async Task A_pend_the_state_shows_is_left_to_the_resuming_transition()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, null, CancellationToken.None);

        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromMinutes(5));
        await rk.Recovery.RefreshAsync(kit.Group, seeded with { Claim = InstanceRecoveryKit.Token }, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("pend|");
    }

    [Fact]
    public async Task A_pend_that_the_stored_acquisition_owns_is_not_released_by_the_pend_hold_and_one_it_does_not_own_is()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, null, CancellationToken.None);
        (await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken)).Should().BeTrue();
        (await rk.Tokens.MarkSrcUncertainAsync(kit.Group, null, TestContext.Current.CancellationToken)).Should().BeTrue("the mark is set during every live acquisition");

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromMinutes(5));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("pend|", "the driver reuses the stored token, so recovery leaves its pend alone");
        (await rk.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken)).Should().Be(new AcquisitionToken(InstanceRecoveryKit.Token, true), "recovery never clears the token or the mark while the Src shows a live pend");

        await rk.Tokens.ClearAsync(kit.Group, null, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromSeconds(1));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.SrcFieldAsync()).Should().StartWith("idle|", "with no acquisition behind it the pend is released after the hold");
    }

    [Fact]
    public async Task A_mirror_pend_that_the_stored_acquisition_owns_is_never_released_by_recovery_whatever_ptu_says_or_the_hold_or_the_src_read()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.DstClaim.PendAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);
        await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken);

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.MirrorFieldAsync()).Should().StartWith("pend|", "between the mirror PEND and the mark of the Src PEND");

        await rk.Tokens.MarkSrcUncertainAsync(kit.Group, null, TestContext.Current.CancellationToken);
        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromMinutes(5));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        await rk.SrcClaim.PendAsync("im:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        await kit.RawSrc.KeyDeleteAsync(rk.SrcClaimKey);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromMinutes(5));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().StartWith("pend|", "the hold cancels nothing: only the acquisition or an abandon settles its own mirror");
        (await rk.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken)).Should().Be(new AcquisitionToken(InstanceRecoveryKit.Token, true));
    }

    [Fact]
    public async Task A_settled_claim_of_an_earlier_token_never_deletes_the_baselines_of_a_newer_acquisition()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        const string Older = "fedcba9876543210fedcba9876543210";
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, TestContext.Current.CancellationToken))!.Value;
        await rk.SeedBaselineAsync("dst", new AdmissionBaseline(generation, InstanceRecoveryKit.Token));
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(generation, InstanceRecoveryKit.Token));
        await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken);
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + kit.Group, $"idle|{Older}|inst|5:S0");

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken))!.Token.Should().Be(InstanceRecoveryKit.Token, "the baseline is of another token than the settled claim");
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken))!.Token.Should().Be(InstanceRecoveryKit.Token);

        // The baseline of the settled token itself goes, unless pt already names a newer acquisition.
        await rk.SeedBaselineAsync("dst", new AdmissionBaseline(generation, Older));
        await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken))!.Token.Should().Be(Older, "a newer acquisition holds pt");

        await rk.Tokens.ClearAsync(kit.Group, null, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
    }

    [Fact]
    public async Task A_src_pend_that_lands_after_the_recovery_read_within_the_hold_releases_nothing()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.DstClaim.PendAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);
        await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken);
        await rk.Tokens.MarkSrcUncertainAsync(kit.Group, null, TestContext.Current.CancellationToken);

        // The read shows no Src pend, but the pend whose reply was lost has not landed yet.
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.MirrorFieldAsync()).Should().StartWith("pend|", "one read showing no pend is not enough");
        (await rk.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken)).Should().NotBeNull();

        await rk.SrcClaim.PendAsync("im:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);
        rk.Time.Advance(kit.Options.ClaimPendHold / 2);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().StartWith("pend|");
        (await rk.SrcFieldAsync()).Should().StartWith("pend|");
        (await rk.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken)).Should().Be(new AcquisitionToken(InstanceRecoveryKit.Token, true));
    }

    [Fact]
    public async Task A_mirror_pend_with_no_acquisition_and_no_src_field_is_released_only_after_the_pend_hold()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await rk.DstClaim.PendAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.MirrorFieldAsync()).Should().StartWith("pend|");

        rk.Time.Advance(kit.Options.ClaimPendHold + TimeSpan.FromSeconds(1));
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
    }

    [Fact]
    public async Task The_decorator_forwards_the_acquisition_token_and_the_commit_guard_to_the_instance_claim()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();

        var first = await rk.Steps.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken);
        var again = await rk.Steps.AcquireTokenAsync(kit.Group, null, TestContext.Current.CancellationToken);

        first.Should().NotBeNull();
        again.Should().Be(first, "the stored token is reused, which only the instance claim does");
        (await rk.Tokens.ReadAsync(kit.Group, TestContext.Current.CancellationToken))!.Token.Should().Be(first);

        var guard = await rk.Steps.CommitGuardAsync(kit.Group, first, null, TestContext.Current.CancellationToken);

        guard.Should().NotBeNull("an unproven marker is stopped by the instance claim, not passed by the default");
        guard.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
    }

    [Fact]
    public async Task The_baseline_follows_an_open_mirror_only_after_read_back_in_the_promoted_dst_generation()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        var gate = new DstAdmissionGate(kit.Generations, rk.Baselines);
        var first = (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken))!;
        (await gate.CheckAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Admit.Should().BeTrue();

        // A promotion that kept the OPEN mirror and the control records: the status matches, the baseline is of the old generation.
        kit.Generations.Change(RecordSide.Dst);
        (await gate.CheckAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Admit.Should().BeFalse();

        // The generation keeps changing during read-back, so the baseline stays and the gate keeps refusing.
        var unstable = 0;
        kit.Generations.Rewrite = (side, _, actual) => side == RecordSide.Dst && actual is { } g ? g with { ReplicationId = "unstable" + Interlocked.Increment(ref unstable) } : actual;
        await rk.Recovery.RefreshAsync(kit.Group, moved, TestContext.Current.CancellationToken);
        kit.Generations.Rewrite = null;

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().Be(first, "read-back failed in the changing generation");
        (await gate.CheckAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Admit.Should().BeFalse();

        await rk.Recovery.RefreshAsync(kit.Group, moved, TestContext.Current.CancellationToken);

        var now = (await kit.Generations.ReadAsync(RecordSide.Dst, TestContext.Current.CancellationToken))!.Value;
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().Be(new AdmissionBaseline(now, InstanceRecoveryKit.Token));
        (await gate.CheckAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Admit.Should().BeTrue("the OPEN read back in the new generation moved the baseline");
        (await rk.MirrorFieldAsync()).Should().StartWith("open|");
    }

    [Fact]
    public async Task A_baseline_whose_token_pt_names_is_never_removed_and_one_that_pt_does_not_name_is_an_orphan()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await SeedOrphanAsync(rk);
        await rk.Tokens.WriteAsync(kit.Group, InstanceRecoveryKit.Token, null, TestContext.Current.CancellationToken);

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull("pt names the token");
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();

        await rk.Tokens.WriteAsync(kit.Group, "fedcba9876543210fedcba9876543210", null, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull("pt names another live acquisition, which owns the baselines");

        await rk.Tokens.ClearAsync(kit.Group, null, TestContext.Current.CancellationToken);
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);
        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
    }

    [Theory]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_baseline_whose_token_holds_a_live_claim_on_either_server_is_never_removed(string side)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await SeedOrphanAsync(rk);
        _ = side == "src"
            ? await rk.SrcClaim.PendAsync("im:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty)
            : await rk.DstClaim.PendAsync("imd:" + kit.Group, InstanceRecoveryKit.Token, InstanceMoveClaim.Descriptor, string.Empty);

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_recovery_that_has_lost_the_lease_removes_no_orphan_baseline_and_one_that_holds_it_does()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        await SeedOrphanAsync(rk);
        var lead = kit.Placement.Names(RecordSide.Dst).Lead(kit.Group);
        rk.Fence = _ => new LeaseFence(lead, "holder");

        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull("the lease is not the caller's");
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().NotBeNull();

        await kit.RawDst.StringSetAsync(lead, "holder");
        await rk.Recovery.RefreshAsync(kit.Group, seeded, TestContext.Current.CancellationToken);

        (await rk.Baselines.ReadDstAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
        (await rk.Baselines.ReadSrcAsync(TwoServerKit.App, TestContext.Current.CancellationToken)).Should().BeNull();
    }

    private static StageDriver AbandonDriver(InstanceRecoveryKit rk, LeaseFence fence)
    {
        var kit = rk.Kit;
        var fleet = new SimulatedFleet(rk.Store, kit.Group);
        fleet.All(node => node.Fl = 0);
        var topology = new MultiplexerTopology(kit.DstMux, string.Empty, true, kit.DstCapabilities.Version);
        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        var services = new StageDriverServices(
            rk.Store,
            scripts,
            kit.Placement.Names(RecordSide.Dst),
            kit.Sequence,
            new PreflightChecker(topology, kit.Options, kit.Time),
            new BarrierLedger(kit.Options, kit.Time),
            fleet,
            new FakeGroupFacts { Claims = true },
            rk.Steps,
            new FakeGroupData(),
            new FakeMoverStatus(),
            _ => true,
            Fence: _ => fence);
        var options = new StageDriverOptions();
        return new StageDriver(services, options, kit.Options, new FlagViews(options, kit.Time), new ViewStability(kit.Time), kit.Time);
    }

    private static async Task AssertReleaseFencesMissingClaimAsync(InstanceRecoveryKit rk, StateRecord terminal, bool sourcePeer, Func<Task<string?>> surviving, CancellationToken ct)
    {
        var kit = rk.Kit;
        var missing = sourcePeer ? rk.SrcClaim : rk.DstClaim;
        var revision = await missing.ReadFieldAsync(ClaimGrammar.PendRevision, ct) ?? ClaimGrammar.NoPointer;
        var peer = sourcePeer ? kit.RawSrc : kit.RawDst;
        var control = sourcePeer ? kit.SrcRecord : kit.DstRecord;
        var currentId = await peer.HashGetAsync(control, StateFields.Id);
        await peer.HashSetAsync(control, StateFields.Id, MoveScripts.NewNonce());
        await rk.Recovery.RefreshAsync(kit.Group, terminal, ct);
        (await surviving()).Should().StartWith("open|");
        await peer.HashSetAsync(control, StateFields.Id, currentId);

        await rk.Recovery.RefreshAsync(kit.Group, terminal, ct);
        (await surviving()).Should().Be($"idle|{InstanceRecoveryKit.Token}|inst|{terminal.Ep}:S0");
        var field = (sourcePeer ? "im:" : "imd:") + kit.Group;
        (await missing.PendAsync(field, InstanceRecoveryKit.Token, "inst", string.Empty)).Should().Be(ClaimCodes.TokenSpent);
        var tombstone = (await missing.ReadFieldAsync(field, ct))!;
        (await missing.DropAsync(field, tombstone, "remove the recovery tombstone")).Should().Be(ClaimCodes.Done);
        (await missing.PendAsync(field, InstanceRecoveryKit.Token, "inst", string.Empty, revision)).Should().BeNegative("the recovery fence survives operator removal of the tombstone");
    }

    private static async Task<(StateRecord Published, string Certificate)> ReleaseToOffAsync(InstanceRecoveryKit rk, StateRecord moved)
    {
        var kit = rk.Kit;
        var epoch = moved.Ep + 1;
        var token = InstanceRecoveryKit.Token;
        var options = new SequenceOptions(Release: $"{token}:{epoch}:S0", BeforeDurable: async cancel =>
        {
            (await rk.Steps.CertifyAsync(kit.Group, token, epoch, KeyMoveStates.Off, null, cancel)).Should().Be(ClaimOutcome.Done);
            return null;
        });
        (await kit.RunAsync(moved, TwoServerKit.Target(moved, KeyMoveStates.Off, "none"), options)).Outcome.Should().Be(TransitionOutcome.Completed);
        return ((await kit.ReadStateAsync())!, $"{epoch}:S0");
    }

    private static async Task SeedOrphanAsync(InstanceRecoveryKit rk)
    {
        var generation = (await rk.Kit.Generations.ReadAsync(RecordSide.Dst, TestContext.Current.CancellationToken))!.Value;
        await rk.SeedBaselineAsync("dst", new AdmissionBaseline(generation, InstanceRecoveryKit.Token));
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(generation, InstanceRecoveryKit.Token));
    }
}
