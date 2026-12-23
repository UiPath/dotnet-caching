using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class FormatMoveEnableTests(TwoServerFixture fixture)
{
    private const long FencedThroughEpoch = 8_000_000_000_000_000;
    private const string OtherId = "another-move";
    private const string OtherToken = "fedcba9876543210fedcba9876543210";
    private const string ForceReason = "The backup was lost.";
    private const string StolenLease = "stolen-lease";
    private const long ListingBytes = 1 << 20;
    private const string VersionedCache = "vc";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_first_enable_after_a_finished_format_move_clears_its_control_records(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        var old = await kit.RecordAsync(RecordSide.Src);
        old[StateFields.Id].Should().Be(done.Id);
        old[StateFields.State].Should().Be(KeyMoveStates.Done);
        old[StateFields.Durable].Should().Be("1");
        (await run.ClaimValueAsync())!.Status.Should().Be(ClaimGrammar.Closed);

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        result.Id.Should().NotBe(done.Id);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(result.Id);
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Id].Should().Be(result.Id);
        kit.Reports.Should().NotContain(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert);
    }

    // The documented handoff from a preview that stored the state outside the connection prefix.
    [Fact]
    public async Task A_format_move_state_left_outside_the_prefix_is_enabled_after_it_is_copied_under_it()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        await run.ToSweptAsync();
        var source = kit.SrcMux.GetDatabase();
        var unprefixed = run.State.StateKey;
        var prefixed = (RedisKey)(kit.SrcPrefix + (string?)unprefixed);
        (await source.KeyRenameAsync(prefixed, unprefixed)).Should().BeTrue();

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Reports.Should().Contain((InstanceTransitionSequence.EnableRefusedAlert, $"{kit.Group}: record_survives"));

        (await source.KeyCopyAsync(unprefixed, prefixed)).Should().BeTrue();
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
        await source.KeyDeleteAsync(unprefixed);
    }

    // The same handoff for a move that was aborted on the preview: a node with no earlier view of the group reads it closed until the state is copied.
    [Fact]
    public async Task An_aborted_format_move_left_outside_the_prefix_is_written_again_after_its_state_is_copied_under_it()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        await run.ToStageAsync(KeyMoveStates.Copying);
        var off = await run.ToOffAsync();
        var source = kit.SrcMux.GetDatabase();
        var unprefixed = run.State.StateKey;
        var prefixed = (RedisKey)(kit.SrcPrefix + (string?)unprefixed);
        (await source.KeyRenameAsync(prefixed, unprefixed)).Should().BeTrue();

        var missing = await RulesOfAFreshNodeAsync(kit.Group);
        missing.Writes.Should().Be(WriteRule.FailClosed);
        missing.Alerts.Should().Contain("state_missing");
        var neverMoved = await RulesOfAFreshNodeAsync(kit.Group + "-never-moved");
        neverMoved.Writes.Should().Be(WriteRule.Follow);
        neverMoved.Alerts.Should().BeEmpty();

        (await source.KeyCopyAsync(unprefixed, prefixed)).Should().BeTrue();
        var copied = await RulesOfAFreshNodeAsync(kit.Group);
        copied.Writes.Should().Be(WriteRule.Follow);
        copied.Alerts.Should().BeEmpty();
        (await run.State.Store.ReadAsync(kit.Group, Ct))!.Id.Should().Be(off.Id);
        await source.KeyDeleteAsync(unprefixed);

        async Task<GroupRules> RulesOfAFreshNodeAsync(string group)
        {
            var monitor = new GroupStateMonitor(run.State.Store, run.State.Options, run.State.Time);
            monitor.Register([new GroupRegistration(group, Flagged: true, Listed: false)]);
            await monitor.StepAsync(group, Ct);
            return monitor.RulesFor(group);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_force_init_after_a_finished_format_move_clears_its_control_records(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var commands = new StageCommands(recovery.Store, kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), kit.Placement.Names(RecordSide.Dst));

        var result = await commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", ForceReason, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        result.Id.Should().NotBe(done.Id);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(result.Id);
        kit.Reports.Should().NotContain(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert || report.Kind == InstanceTransitionSequence.ForceInitRefusedAlert);
    }

    [Theory]
    [InlineData(true, "other_id")]
    [InlineData(false, "other_id")]
    [InlineData(true, "not_swept")]
    [InlineData(false, "not_swept")]
    [InlineData(true, "claim_open")]
    [InlineData(false, "claim_open")]
    [InlineData(true, "other_token")]
    [InlineData(false, "other_token")]
    [InlineData(true, "no_claim_field")]
    [InlineData(false, "no_claim_field")]
    [InlineData(true, "live_stage")]
    [InlineData(false, "live_stage")]
    [InlineData(true, "not_durable")]
    [InlineData(false, "not_durable")]
    public async Task A_control_record_the_state_does_not_prove_finished_is_kept_and_the_enable_is_refused(bool scripts, string scenario)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: scenario is "other_id" or "not_durable" or "not_swept" or "claim_open" or "other_token" or "no_claim_field");
        var stage = scenario == "live_stage" ? KeyMoveStates.Copying : KeyMoveStates.Done;
        var state = scenario is "other_id" or "not_durable" or "not_swept" or "claim_open" or "other_token" or "no_claim_field" ? await run.ToSweptAsync() : await run.ToStageAsync(stage);
        var held = state.Id;
        if (scenario == "other_id")
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);
            held = OtherId;
        }
        else if (scenario == "not_swept")
        {
            await run.State.ControlDb.HashDeleteAsync(run.State.StateKey, StateFields.Swept);
        }
        else if (scenario == "claim_open")
        {
            var claim = (await run.ClaimValueAsync())!;
            await kit.RawSrc.HashSetAsync(kit.Placement.Claim(RecordSide.Src).Key, run.ClaimField, $"{ClaimGrammar.Open}|{claim.Token}|{claim.Descriptor}|{claim.Cert}");
        }
        else if (scenario == "other_token")
        {
            var claim = (await run.ClaimValueAsync())!;
            await kit.RawSrc.HashSetAsync(kit.Placement.Claim(RecordSide.Src).Key, run.ClaimField, $"{ClaimGrammar.Closed}|{OtherToken}|{claim.Descriptor}|{claim.Cert}");
        }
        else if (scenario == "no_claim_field")
        {
            state.Claim.Should().NotBeEmpty();
            await kit.RawSrc.HashDeleteAsync(kit.Placement.Claim(RecordSide.Src).Key, run.ClaimField);
        }
        else if (scenario == "not_durable")
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Durable, "0");
        }

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Reports.Should().Contain((InstanceTransitionSequence.EnableRefusedAlert, $"{kit.Group}: record_survives"));
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(held);
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Fact]
    public async Task A_refused_enable_alerts_once_per_reason()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        kit.Reports.Count(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert).Should().Be(1);

        kit.Generations.Unknown(RecordSide.Src, true);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Generations.Unknown(RecordSide.Src, false);

        kit.Reports.Where(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert).Select(report => report.Detail).Should()
            .Equal($"{kit.Group}: record_survives", $"{kit.Group}: generation_unreadable");
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
    }

    [Fact]
    public async Task A_refusal_after_a_successful_enable_alerts_again_for_the_same_reason()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        var refusal = (InstanceTransitionSequence.EnableRefusedAlert, $"{kit.Group}: record_survives");
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Reports.Count(report => report == refusal).Should().Be(1);

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, done.Id);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
        await Task.WhenAll(kit.RawDst.KeyDeleteAsync(kit.StateKey), kit.RawDst.KeyDeleteAsync(kit.DstRecord));

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Reports.Count(report => report == refusal).Should().Be(2);
    }

    [Fact]
    public async Task A_control_record_that_changes_before_the_watched_delete_is_kept()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: false, DstScripts: false));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        await run.ToSweptAsync();
        var changed = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "src:clear" && !changed)
            {
                changed = true;
                await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        changed.Should().BeTrue();
        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(OtherId);
    }

    [Fact]
    public async Task A_refused_init_raises_no_enable_alert()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);

        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        kit.Reports.Should().NotContain(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refusal_after_an_enable_that_resumed_a_pending_one_alerts_again(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        var refusal = (InstanceTransitionSequence.EnableRefusedAlert, $"{kit.Group}: record_survives");
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, OtherId);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, done.Id);
        if (!scripts)
        {
            kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        }

        var cut = new TwoServerKit.Cut(RecordSide.Dst, scripts ? "CMT" : "cmt", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        cut.Fired.Should().BePositive();
        kit.Cuts.Clear();

        var created = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        created.Code.Should().Be(MoveScripts.StateCreated);
        (await kit.RecordAsync(RecordSide.Src)).Should().ContainKey(StateFields.Id).WhoseValue.Should().Be(created.Id);
        await Task.WhenAll(kit.RawDst.KeyDeleteAsync(kit.StateKey), kit.RawDst.KeyDeleteAsync(kit.DstRecord));
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        kit.Reports.Count(report => report == refusal).Should().Be(2);
    }

    [Fact]
    public async Task An_enable_refused_on_a_pending_state_alerts_and_one_on_a_durable_state_does_not()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "CMT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        kit.Cuts.Clear();
        var cacheSet = await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.CacheSet);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CacheSet, OtherId);

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        kit.Reports.Should().Contain((InstanceTransitionSequence.EnableRefusedAlert, $"{kit.Group}: pending_mismatch"));
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CacheSet, cacheSet);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
        var alerts = kit.Reports.Count(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert);

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        kit.Reports.Count(report => report.Kind == InstanceTransitionSequence.EnableRefusedAlert).Should().Be(alerts);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_removal_that_completes_between_the_state_read_and_the_delete_leaves_a_working_enable(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        await run.ToSweptAsync();
        RemoveOutcome? removed = null;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "src:clear" && removed is null)
            {
                removed = await run.Removal.RemoveGroupAsync(kit.Group, run.Kit.Fence, Ct);
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        kit.BeforeExecAsync = null;
        if (result.Code != MoveScripts.StateCreated)
        {
            result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        }

        removed.Should().Be(RemoveOutcome.Removed);
        result.Code.Should().Be(MoveScripts.StateCreated);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(result.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_removal_that_runs_after_the_clean_up_leaves_a_working_enable(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        await run.ToSweptAsync();
        RemoveOutcome? removed = null;
        kit.BeforeExecAsync = async step =>
        {
            if (step.StartsWith("dst:", StringComparison.Ordinal) && removed is null && (await kit.RecordAsync(RecordSide.Src)).Count == 0)
            {
                removed = await run.Removal.RemoveGroupAsync(kit.Group, run.Kit.Fence, Ct);
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        kit.BeforeExecAsync = null;
        if (result.Code != MoveScripts.StateCreated)
        {
            result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        }

        removed.Should().NotBeNull();
        result.Code.Should().Be(MoveScripts.StateCreated);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(result.Id);
    }

    [Fact]
    public async Task A_server_generation_that_changes_before_the_delete_keeps_the_control_records()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        var changed = false;
        kit.BeforeExecAsync = step =>
        {
            if (step == "src:clear" && !changed)
            {
                changed = true;
                kit.Generations.Change(RecordSide.Src);
            }

            return Task.CompletedTask;
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        changed.Should().BeTrue();
        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(done.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_lease_lost_before_the_clean_up_keeps_the_control_records(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var done = await run.ToSweptAsync();
        var stolen = false;
        kit.Generations.Rewrite = (side, _, generation) =>
        {
            if (side == RecordSide.Src && !stolen)
            {
                stolen = true;
                kit.RawDst.StringSet(kit.Placement.Lead(kit.Group).Key, StolenLease);
            }

            return generation;
        };

        await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        stolen.Should().BeTrue();
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(done.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_instance_start_after_a_format_move_with_its_leader_dry_run_finds_no_foreign_source_key(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true, leaderDryRun: true);
        await run.ToSweptAsync();
        run.Kit.DryRuns.Should().Be(1);
        (await run.State.ControlDb.KeyTypeAsync(run.State.Names.DryRun(kit.Group))).Should().Be(RedisType.Hash);
        await run.StopLeaderAsync();
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);

        var inventory = await SourceInventory(kit).ReadAsync(ListingBytes, Ct);

        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Invalid.Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_instance_start_after_a_format_move_of_a_versioned_cache_finds_no_foreign_source_key(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await using var run = await FormatMoveRun.StartAsync(kit, sweeps: true);
        var cache = new KeyMoveCache(VersionedCache, kit.Group, false, false, false, null, "l:*", k => k, k => k, "n:*", k => k, k => k)
        {
            Version = "v2",
            PreviousVersion = "v1",
            StandardPatternOf = v => $"n:{v}:*",
        };

        // An in-place node stamps the versions of its versioned caches on the raw database it moves (KeyMoveNode.cs:492, :807).
        await new VersionRegistry([cache], kit.Time).StampAsync(run.State.ControlDb, run.State.Names, kit.Group, Ct);
        await run.ToSweptAsync();
        (await run.State.ControlDb.KeyTypeAsync(run.State.Names.Versions(kit.Group, VersionedCache))).Should().Be(RedisType.SortedSet);
        (await run.State.ControlDb.KeyTypeAsync(run.State.Names.VersionAnchors(kit.Group, VersionedCache))).Should().Be(RedisType.Hash);
        (await run.State.ControlDb.KeyTypeAsync(run.State.Names.VersionSeed(kit.Group, VersionedCache))).Should().Be(RedisType.String);
        await run.StopLeaderAsync();
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);

        var inventory = await SourceInventory(kit).ReadAsync(ListingBytes, Ct);

        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Invalid.Should().Be(0);
    }

    // The source inventory the instance start gate reads.
    private static InstanceInventoryReader SourceInventory(TwoServerKit kit)
    {
        var side = new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]);
        var topology = new MultiplexerTopology(kit.SrcMux, string.Empty, true, kit.SrcCapabilities.Version);
        var raw = kit.Views.Raw(RecordSide.Src);
        var scanner = new MasterScanner(kit.SrcMux.GetServers, topology, raw.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        return new InstanceInventoryReader(scanner, side, raw, new InstanceKeyRegistration((_, _) => null), kit.Time);
    }
}
