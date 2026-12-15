using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The two-server sample on two real servers, and a Dst that goes down after the first Src write and before DURABLE.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class TwoServerStateReaderTests(TwoServerFixture fixture)
{
    [Fact]
    public async Task A_warm_poll_compares_both_records_before_accepting_a_changed_state()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var monitor = new GroupStateMonitor(Reader(kit, kit.RawSrc, kit.RawDst), kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);
        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(kit.Group, ct);

        await kit.RawDst.HashSetAsync(kit.StateKey, Record(state.Ep + 1, "other", "S1", "1", "0"));
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(state.Ep + 1, "survivor", "S1", "1", "0"));
        await monitor.StepAsync(kit.Group, ct);

        monitor.RulesFor(kit.Group).Writes.Should().Be(WriteRule.FailClosed);
        monitor.RulesFor(kit.Group).Alerts.Should().Contain("identity_conflict");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Startup_and_each_failed_dst_poll_use_only_the_src_for_control_evidence(bool srcRecordAtStartup)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var group = kit.Group;
        var dstReads = new List<string>();
        var dstDown = InterceptingProxy.Wrap(kit.RawDst, (method, _) =>
        {
            dstReads.Add(method.Name);
            throw Down();
        });
        var names = kit.Placement.Names(RecordSide.Dst);
        var sampler = new ControlSampler(dstDown, names, new MultiplexerTopology(kit.DstMux, string.Empty, true, kit.DstCapabilities.Version));
        var store = new StateStore(dstDown, names, new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), sampler, kit.Time);
        var reader = new DeferredStateReader();
        reader.Attach(new TwoServerStateReader(store, sampler, new SrcRecordReader(kit.RawSrc, kit.Placement.Names(RecordSide.Src))));
        var monitor = new GroupStateMonitor(reader, kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(group, false, true, InstanceMove: true)]);

        if (srcRecordAtStartup)
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(1, "initial", "S1", "1", "0"));
        }

        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(group, ct);
        var startup = monitor.RulesFor(group);
        startup.Writes.Should().Be(WriteRule.Follow);
        startup.Acting?.Ep.Should().Be(srcRecordAtStartup ? 1L : null);
        startup.Ready.Should().BeTrue();
        dstReads.Should().Equal("HashGetAllAsync");

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(2, "new", "S1", "1", "0"));
        kit.Time.Advance(kit.Options.RetryInterval);
        dstReads.Clear();
        await monitor.StepAsync(group, ct);
        monitor.RulesFor(group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Ep == 2 && r.Ready);
        dstReads.Should().Equal("HashGetAllAsync");
    }

    [Fact]
    public async Task An_unsupported_src_probe_is_reported_through_the_deferred_reader()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => throw Down());
        var alerts = new List<string>();
        var reader = new DeferredStateReader();
        reader.Attach(DstStore(kit, dst));
        var monitor = new GroupStateMonitor(reader, kit.Options, kit.Time, (_, code) => alerts.Add(code));
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);

        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(kit.Group, ct);
        await monitor.StepAsync(kit.Group, ct);

        alerts.Count(code => code == "src_probe_unsupported").Should().Be(1);
        monitor.RulesFor(kit.Group).Writes.Should().Be(WriteRule.FailClosed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task A_failed_dst_sample_is_retried_and_then_exposes_the_dst_record_conflict(bool listed, bool stateAppearsAfterProbe)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        if (!listed && !stateAppearsAfterProbe)
        {
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        }

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(seeded.Ep, seeded.Id, seeded.State, "1", "0"));
        await kit.RawDst.HashSetAsync(kit.DstRecord, Record(seeded.Ep, "other", seeded.State, "1", "0"));
        var samplerDown = true;
        var stateReads = 0;
        var controlReads = 0;
        var dst = InterceptingProxy.Wrap(kit.RawDst, (method, _) =>
        {
            if (stateAppearsAfterProbe && method.Name == nameof(IDatabase.HashGetAllAsync) && ++stateReads == 1)
            {
                return Task.FromResult(Array.Empty<HashEntry>());
            }

            if (samplerDown && method.Name == nameof(IDatabase.HashGetAsync) && ++controlReads == (stateAppearsAfterProbe ? 2 : 1))
            {
                throw Down();
            }

            return InterceptingProxy.Proceed;
        });
        var monitor = new GroupStateMonitor(Reader(kit, kit.RawSrc, dst), kit.Options, kit.Time);
        var tracker = monitor.Register([new GroupRegistration(kit.Group, Flagged: true, Listed: listed, InstanceMove: true)]).Single();

        var ct = TestContext.Current.CancellationToken;
        (await monitor.StepAsync(kit.Group, ct)).Should().Be(kit.Options.RetryInterval);
        tracker.View().DstReadFailed.Should().BeTrue();
        tracker.View().DstSampleFailed.Should().BeTrue();
        tracker.View().SampleKnown.Should().BeTrue("a failed Dst sample probes the Src, as a failed Dst read does");
        monitor.CurrentState(kit.Group).Should().BeNull();
        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Id == seeded.Id, "with nPop 0 the durable Src record decides");

        await kit.RawDst.HashSetAsync(kit.StateKey,
            [new(StateFields.Ep, seeded.Ep), new(StateFields.Id, seeded.Id), new(StateFields.State, seeded.State), new(StateFields.Durable, "1")]);
        samplerDown = false;
        kit.Time.Advance(kit.Options.RetryInterval);
        await monitor.StepAsync(kit.Group, ct);

        tracker.View().DstReadFailed.Should().BeFalse();
        tracker.View().DstSampleFailed.Should().BeFalse();
        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict"));
    }

    [Fact]
    public async Task A_failed_dst_state_read_after_sampling_still_uses_the_src_fallback()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(seeded.Ep + 1, "src", "S1", "1", "0"));
        var stateReads = 0;
        var srcReads = 0;
        var dst = InterceptingProxy.Wrap(kit.RawDst, (method, _) =>
            method.Name == nameof(IDatabase.HashGetAllAsync) && ++stateReads == 2 ? throw Down() : InterceptingProxy.Proceed);
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) =>
        {
            srcReads++;
            return InterceptingProxy.Proceed;
        });
        var monitor = new GroupStateMonitor(Reader(kit, src, dst), kit.Options, kit.Time);
        var tracker = monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]).Single();

        (await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken)).Should().Be(kit.Options.RetryInterval);

        tracker.View().DstReadFailed.Should().BeTrue();
        tracker.View().DstSampleFailed.Should().BeFalse();
        srcReads.Should().Be(2, "the failed state read requires a fresh Src probe");
        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Id == "src");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_src_sample_failure_keeps_the_dst_state_fresh_and_retries_the_src(bool startup)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var seeded = await kit.SeedAsync();
        var srcDown = startup;
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) => srcDown ? throw Down() : InterceptingProxy.Proceed);
        var monitor = new GroupStateMonitor(Reader(kit, src, kit.RawDst), kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);
        if (!startup)
        {
            await monitor.StepAsync(kit.Group, ct);
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
            await monitor.StepAsync(kit.Group, ct);
            srcDown = true;
        }

        var ep = seeded.Ep + 1;
        await kit.RawDst.HashSetAsync(kit.StateKey,
            [new(StateFields.Ep, ep), new(StateFields.Id, "new"), new(StateFields.State, "S3"), new(StateFields.NPop, 1), new(StateFields.Durable, "1")]);
        kit.Time.Advance(TimeSpan.FromMinutes(10));
        (await monitor.StepAsync(kit.Group, ct)).Should().Be(kit.Options.RetryInterval);
        var rules = monitor.RulesFor(kit.Group);
        rules.Acting?.Ep.Should().Be(ep);
        rules.Alerts.Should().Contain("src_unreachable").And.NotContain("dst_unreachable");

        srcDown = false;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(ep, "other", "S3", "1", "1"));
        await monitor.StepAsync(kit.Group, ct);
        monitor.RulesFor(kit.Group).Alerts.Should().Contain("identity_conflict").And.NotContain("src_unreachable");
    }

    [Theory]
    [InlineData(0, "S1")]
    [InlineData(1, "S3")]
    public async Task A_missing_src_record_during_a_dst_outage_preserves_the_last_known_identity(int np, string state)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey, [new(StateFields.State, state), new(StateFields.NPop, np)]);
        var dstDown = false;
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => dstDown ? throw Down() : InterceptingProxy.Proceed);
        var monitor = new GroupStateMonitor(Reader(kit, kit.RawSrc, dst), kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);

        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(kit.Group, ct);
        dstDown = true;
        await monitor.StepAsync(kit.Group, ct);

        var rules = monitor.RulesFor(kit.Group);
        rules.Acting?.Ep.Should().Be(seeded.Ep);
        rules.Writes.Should().Be(np == 0 ? WriteRule.Follow : WriteRule.FailClosed);
        rules.Alerts.Should().Contain("dst_unreachable");
    }

    [Fact]
    public async Task A_retired_group_keeps_s5_reads_on_the_dst_and_stops_probing_the_src()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey,
            [new(StateFields.State, "S5"), new(StateFields.NPop, 1), new(StateFields.Swept, seeded.Id), new(StateFields.Release, "released")]);
        var srcCalls = 0;
        var dstDown = false;
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) => { srcCalls++; return InterceptingProxy.Proceed; });
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => dstDown ? throw Down() : InterceptingProxy.Proceed);
        var monitor = new GroupStateMonitor(Reader(kit, src, dst), kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);

        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(kit.Group, ct);
        srcCalls = 0;
        kit.Time.Advance(kit.Options.StaleAfter(kit.Options.SlowPollInterval) + TimeSpan.FromTicks(1));
        var stale = monitor.RulesFor(kit.Group);
        stale.Reads.Should().Be(ReadRule.Follow);
        stale.Writes.Should().Be(WriteRule.FailClosed);

        dstDown = true;
        await monitor.StepAsync(kit.Group, ct);
        dstDown = false;
        await monitor.StepAsync(kit.Group, ct);
        srcCalls.Should().Be(0);
    }

    [Fact]
    public async Task A_pod_retires_from_the_src_and_advertises_it_only_once_its_snapshot_shows_the_sweep_and_the_release_and_no_older_unit_is_in_flight()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey, [new(StateFields.State, KeyMoveStates.Done), new(StateFields.NPop, 1), new(StateFields.Swept, seeded.Id)]);
        GroupRegistration[] groups = [new(kit.Group, false, true, InstanceMove: true)];
        var monitor = new GroupStateMonitor(Reader(kit, kit.RawSrc, kit.RawDst), kit.Options, kit.Time);
        monitor.Register(groups);
        var poller = new StageFlagPoller(new NoStage(), _ => true, kit.Options, kit.Time);
        var gate = new EpochGate();
        var adverts = new KeyMoveAdvertTokens(groups, _ => [], poller, monitor, gate, monitor);
        var ct = TestContext.Current.CancellationToken;
        gate.Switch(kit.Group, 0, "copying");
        var older = gate.Enter(kit.Group)!;

        await monitor.StepAsync(kit.Group, ct);
        monitor.SrcRetired(kit.Group).Should().BeFalse("the claim is not released yet");
        Tokens().Should().NotContain(NodeAdvert.SourceRetired(kit.Group));

        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Release, "released");
        kit.Time.Advance(kit.Options.SlowPollInterval);
        await monitor.StepAsync(kit.Group, ct);

        monitor.SrcRetired(kit.Group).Should().BeTrue();
        var done = monitor.CurrentState(kit.Group)!;
        gate.Switch(kit.Group, done.Ep, done.Id);
        using (gate.Enter(kit.Group))
        {
            Tokens().Should().NotContain(NodeAdvert.SourceRetired(kit.Group), "a unit admitted under the copy identity may still use the src");
            older.Dispose();
            using (gate.Enter(kit.Group, promotion: true))
            {
                Tokens().Should().NotContain(NodeAdvert.SourceRetired(kit.Group), "a promotion unit reads the src");
            }

            Tokens().Should().Contain($"sx={kit.Group}:0", "a unit under the done identity uses only the dst");
        }

        using var idle = gate.EnterIdle(kit.Group);
        Tokens().Should().Contain(NodeAdvert.SourceRetired(kit.Group), "retirement is for good once advertised");
        new NodeAdvert("n", TimeSpan.Zero, Tokens()).RetiredFromSource(kit.Group).Should().BeTrue();

        List<string> Tokens()
        {
            var tokens = new List<string>();
            adverts.AddTo(tokens);
            return tokens;
        }
    }

    [Fact]
    public async Task Startup_with_both_instances_unreachable_stays_blind()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) => throw Down());
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => throw Down());
        var monitor = new GroupStateMonitor(Reader(kit, src, dst), kit.Options, kit.Time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);

        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(kit.Group);
        rules.Writes.Should().Be(WriteRule.FailClosed);
        rules.Acting.Should().BeNull();
        rules.Alerts.Should().Contain("no_snapshot");
    }

    [Fact]
    public async Task A_newer_dst_only_record_does_not_replace_the_last_known_src_rules_during_a_dst_outage()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var dstDown = false;
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => dstDown ? throw Down() : InterceptingProxy.Proceed);
        var monitor = new GroupStateMonitor(Reader(kit, kit.RawSrc, dst), kit.Options, kit.Time);
        var tracker = monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]).Single();
        var ct = TestContext.Current.CancellationToken;
        await monitor.StepAsync(kit.Group, ct);

        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        await kit.RawDst.HashSetAsync(kit.DstRecord, Record(seeded.Ep + 1, "dst-only", "S3", "0", "1"));
        await monitor.StepAsync(kit.Group, ct);
        await monitor.StepAsync(kit.Group, ct);
        tracker.View().Sample.Should().Match<ControlSample>(s => s.Id == "dst-only" && !s.SrcHome);

        dstDown = true;
        await monitor.StepAsync(kit.Group, ct);

        var rules = monitor.RulesFor(kit.Group);
        rules.Acting?.Ep.Should().Be(seeded.Ep);
        rules.Writes.Should().Be(WriteRule.Follow);
    }

    [Fact]
    public async Task The_sample_takes_the_highest_ep_of_the_src_record_and_the_dst_records_and_flags_two_ids_at_one_ep()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, Record(8, "src", "S1", "1", "0"));
        await kit.RawDst.HashSetAsync(kit.DstRecord, Record(5, "dst", "S1", "1", "0"));

        var higher = (await rk.StateReader.SampleAsync(kit.Group, TestContext.Current.CancellationToken))!;

        higher.Should().Match<ControlSample>(s => s.Ep == 8 && s.Id == "src" && s.SrcHome && s.SrcDurable && s.NPop == 0);

        await kit.RawDst.HashSetAsync(kit.DstRecord, Record(8, "other", "S1", "1", "0"));

        (await rk.StateReader.SampleAsync(kit.Group, TestContext.Current.CancellationToken))!.Conflicting.Should().BeTrue();
        (await rk.StateReader.ProbeAsync(kit.Group, TestContext.Current.CancellationToken))!.Conflicting.Should().BeTrue();
    }

    [Theory]
    [InlineData("X1", "S1", "0")]
    [InlineData("X3", "S3", "1")]
    public async Task A_dst_that_goes_down_before_durable_is_followed_from_the_src_record_writes_wait_then_fail_closed_and_recovery_completes(string transition, string target, string np)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var down = false;
        var dstDown = InterceptingProxy.Wrap(kit.RawDst, (_, _) => down ? throw Down() : InterceptingProxy.Proceed);
        var names = kit.Placement.Names(RecordSide.Dst);
        var topology = new MultiplexerTopology(kit.DstMux, string.Empty, true, kit.DstCapabilities.Version);
        var sampler = new ControlSampler(dstDown, names, topology);
        var store = new StateStore(dstDown, names, new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), sampler, kit.Time);
        var reader = new TwoServerStateReader(store, sampler, new SrcRecordReader(kit.RawSrc, kit.Placement.Names(RecordSide.Src)));
        var monitor = new GroupStateMonitor(reader, kit.Options, time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);
        var seeded = await kit.SeedAsync();
        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);
        monitor.RulesFor(kit.Group).Writes.Should().Be(WriteRule.Follow);

        // The Dst fails after the first Src write: the Src record carries the new identity, the state on the Dst never became durable.
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        var run = target == "S1" ? TwoServerKit.Target(seeded) : TwoServerKit.Target(seeded, "S3") with { NPop = 1 };
        var stuck = await kit.RunAsync(seeded, run);
        stuck.Outcome.Should().NotBe(TransitionOutcome.Completed, transition);
        down = true;
        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        AssertDstOutageRules(monitor.RulesFor(kit.Group), np, run.Ep, seeded.Ep);

        // Recovery: the Dst returns, the leader finishes the transition, and the node follows the new durable state.
        down = false;
        cut.Lift();
        (await kit.ResumeAsync(kit.Group, null, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);
        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Ep == run.Ep && r.Alerts.Count == 0);
    }

    [Fact]
    public async Task A_dst_that_goes_down_with_the_src_record_at_dur_zero_waits_the_transition_wait_then_fails_closed_while_reads_continue()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var down = false;
        var dstDown = InterceptingProxy.Wrap(kit.RawDst, (_, _) => down ? throw Down() : InterceptingProxy.Proceed);
        var names = kit.Placement.Names(RecordSide.Dst);
        var sampler = new ControlSampler(dstDown, names, new MultiplexerTopology(kit.DstMux, string.Empty, true, kit.DstCapabilities.Version));
        var store = new StateStore(dstDown, names, new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), sampler, kit.Time);
        var monitor = new GroupStateMonitor(new TwoServerStateReader(store, sampler, new SrcRecordReader(kit.RawSrc, kit.Placement.Names(RecordSide.Src))), kit.Options, time);
        monitor.Register([new GroupRegistration(kit.Group, false, true, InstanceMove: true)]);
        var seeded = await kit.SeedAsync();
        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        // The Src CTLCOMMIT is cut, so the Src record stays at dur=0 under the new identity.
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Src, "CTLCOMMIT", TwoServerKit.CutMode.Down));
        await kit.RunAsync(seeded, TwoServerKit.Target(seeded, "S3") with { NPop = 1 });
        down = true;
        await monitor.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.WaitThenFailClosed && r.Reads == ReadRule.Follow && r.Acting!.Ep == seeded.Ep);
        time.Advance(kit.Options.TransitionWait + TimeSpan.FromSeconds(1));
        monitor.RulesFor(kit.Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Reads == ReadRule.Follow);
    }

    private static void AssertDstOutageRules(GroupRules rules, string np, long targetEp, long previousEp)
    {
        rules.Alerts.Should().Contain("dst_unreachable");
        if (np == "0")
        {
            rules.Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Ep == targetEp && r.Acting.State == "S1", "an np=0 identity under a matching durable Src record is adopted");
        }
        else
        {
            rules.Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Reads == ReadRule.UnionStandardFirst && r.Acting!.Ep == previousEp, "np=1 stays closed, with reads over the union");
        }
    }

    private static HashEntry[] Record(long ep, string id, string state, string durable, string np) =>
        [new("ep", ep), new("id", id), new("st", state), new("dir", "fwd"), new("dur", durable), new("np", np)];

    private static TwoServerStateReader Reader(TwoServerKit kit, IDatabase src, IDatabase dst) =>
        new(DstStore(kit, dst), DstSampler(kit, dst), new SrcRecordReader(src, kit.Placement.Names(RecordSide.Src)));

    private static StateStore DstStore(TwoServerKit kit, IDatabase dst) =>
        new(dst, kit.Placement.Names(RecordSide.Dst), new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), DstSampler(kit, dst), kit.Time);

    private static ControlSampler DstSampler(TwoServerKit kit, IDatabase dst) =>
        new(dst, kit.Placement.Names(RecordSide.Dst), new MultiplexerTopology(kit.DstMux, string.Empty, true, kit.DstCapabilities.Version));

    private static RedisConnectionException Down() => new(ConnectionFailureType.SocketFailure, CommandFlags.None, "the Dst is down", null, CommandStatus.Unknown);

    private sealed class NoStage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(null);
    }
}
