using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The review fixes of the two-server transition: repairs follow the failure policy, DURABLE is complete only when proven, and a resume keeps the commit marker.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceTransitionSequenceReviewTests(TwoServerFixture fixture)
{
    [Theory]
    [InlineData("ctlsync")]
    [InlineData("ctlcommit")]
    public async Task Control_writes_stop_when_the_destination_lease_key_has_changed(string step)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        await kit.RawDst.KeyExpireAsync(lease.Fence.Key, (TimeSpan?)null);
        kit.OnExec = kind =>
        {
            if (kind == $"dst:{step}")
            {
                kit.RawDst.StringSet(lease.Fence.Key, "successor");
            }
        };

        var result = await kit.RunAsync(state, TwoServerKit.Target(state), Leased(lease));

        lease.HoldsLease.Should().BeTrue();
        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        kit.Trace.Should().Contain($"dst:{step}").And.NotContain($"src:{step}");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task A_lease_lost_after_an_applied_durable_write_with_a_lost_reply_says_the_write_applied()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        await kit.RawDst.KeyExpireAsync(lease.Fence.Key, (TimeSpan?)null);
        var durableSent = false;
        kit.OnExec = kind => durableSent |= kind == "dst:durable";
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Lost));

        var result = await kit.RunAsync(state, TwoServerKit.Target(state), new SequenceOptions(HoldsLease: () => !durableSent && lease.HoldsLease, Fence: lease.Fence));

        result.Outcome.Should().Be(TransitionOutcome.LeaseLost, "the completion after DURABLE is left to the successor");
        result.Detail.Should().Contain("DURABLE is applied");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData("ctlsync")]
    [InlineData("ctlcommit")]
    public async Task A_delayed_control_write_keeps_the_successors_epoch_and_commit_flag(string step)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var seeded = await kit.SeedAsync();
        var old = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        var successor = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await old.TryHoldAsync()).Should().BeTrue();
        await kit.RawDst.KeyExpireAsync(old.Fence.Key, (TimeSpan?)null);
        var queued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deliver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        kit.BeforeExecAsync = command =>
        {
            if (command != $"src:{step}")
            {
                return Task.CompletedTask;
            }

            kit.BeforeExecAsync = null;
            queued.SetResult();
            return deliver.Task;
        };

        var delayed = kit.RunAsync(seeded, TwoServerKit.Target(seeded), Leased(old));
        StateTarget advanced;
        try
        {
            await Task.WhenAny(queued.Task, delayed).WaitAsync(ct);
            queued.Task.IsCompletedSuccessfully.Should().BeTrue();
            await kit.RawDst.KeyDeleteAsync(old.Fence.Key);
            (await successor.TryHoldAsync()).Should().BeTrue();
            await kit.RawDst.KeyExpireAsync(successor.Fence.Key, (TimeSpan?)null);
            (await kit.ResumeAsync(kit.Group, Leased(successor), ct)).Outcome.Should().Be(TransitionOutcome.Completed);
            var committed = (await kit.ReadStateAsync())!;
            advanced = TwoServerKit.Target(committed, KeyMoveStates.Switching);
            var stop = Leased(successor) with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)) };
            (await kit.RunAsync(committed, advanced, stop)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        }
        finally
        {
            deliver.SetResult();
            await delayed;
        }

        var record = await kit.RecordAsync(RecordSide.Src);
        record.Should().Contain(StateFields.Id, advanced.Id).And.Contain(StateFields.Durable, "0");
        record[StateFields.Ep].Should().Be(advanced.Ep.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Theory]
    [InlineData(false, "Dst")]
    [InlineData(true, "Src")]
    public async Task A_surviving_commit_record_recovers_a_lost_marker_on_resume_or_repeated_transit(bool repeat, string survivor)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await kit.RunAsync(seeded, target)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        cut.Lift();
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.CommitBegun);
        var (db, key) = survivor == "Src" ? (kit.RawDst, kit.DstRecord) : (kit.RawSrc, kit.SrcRecord);
        await db.HashSetAsync(key, StateFields.Durable, "0");
        var options = new KeyMoveStateOptions { BarrierRetries = 2, ExpectedReplicasPerMaster = 1 };
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, options, kit.Time);

        var result = repeat
            ? await sequence.RunAsync(kit.Group, StateExpectation.Holding(seeded.Ep, seeded.Id, 1), target, await kit.ApproveAsync(seeded, target), ct)
            : await sequence.ResumeAsync(kit.Group, kit.WithGateRecovery(null), ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.Field(StateFields.CommitBegun).Should().Be(target.Id);
    }

    [Theory]
    [InlineData("run", "local")]
    [InlineData("resume", "server")]
    [InlineData("abandon", "local")]
    [InlineData("resume", "wrong-group")]
    public async Task Invalid_lease_options_fault_each_sequence_entry_point(string entry, string invalid)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var state = await kit.SeedAsync();
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        var options = invalid switch
        {
            "local" => new SequenceOptions(HoldsLease: () => true),
            "server" => new SequenceOptions(Fence: lease.Fence),
            _ => Leased(kit.Placement.CreateLeaderLease(kit.Group + "other", kit.Options, kit.Time)),
        };

        var result = entry switch
        {
            "run" => kit.RunAsync(state, TwoServerKit.Target(state), options),
            "resume" => kit.ResumeAsync(kit.Group, options, ct),
            _ => kit.Sequence.AbandonAsync(kit.Group, false, 0, options, ct),
        };

        var awaitResult = async () => await result;
        await awaitResult.Should().ThrowAsync<ArgumentException>();
        kit.Trace.Should().BeEmpty();
    }

    [Fact]
    public async Task An_entry_address_of_a_cluster_that_is_down_is_no_dst_master_that_blocks_the_preflight()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var node = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 7000);
        const System.Reflection.BindingFlags Internal = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        var configuration = (ClusterConfiguration)typeof(ClusterConfiguration).GetConstructors(Internal).Single()
            .Invoke([null, $"id0 {node}@17000 myself,master - 0 0 1 connected 0-16383", node]);
        var primary = Substitute.For<IServer>();
        primary.EndPoint.Returns(node);
        primary.ServerType.Returns(ServerType.Cluster);
        primary.IsConnected.Returns(true);
        primary.ClusterConfiguration.Returns(configuration);
        var denied = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to run the 'role' command");
        primary.RoleAsync().Returns(Task.FromException<Role>(denied));
        var entry = Substitute.For<IServer>();
        entry.EndPoint.Returns(new System.Net.DnsEndPoint("cache.example", 10000));
        entry.ServerType.Returns(ServerType.Cluster);
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(kit.DstMux, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetServers) ? new[] { entry, primary } : InterceptingProxy.Proceed);
        var dst = InterceptingProxy.Wrap(kit.DstDb, (method, _) =>
            method.Name == "get_Multiplexer" ? mux : InterceptingProxy.Proceed);
        await using var conns = new SideConnections(kit.SrcDb, dst, kit.Options);
        var sequence = new InstanceTransitionSequence(kit.Placement, conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, kit.Time, replicas: TwoServerKit.UnconfirmedModes());

        var result = await sequence.DstPreflightAsync(kit.Group, TestContext.Current.CancellationToken);

        result.Failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData(1, false)]
    public async Task A_denied_role_requires_proof_when_a_replica_count_is_configured(int? expectedReplicas, bool allowed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(ExpectedReplicas: expectedReplicas));
        await kit.SeedAsync();
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(true);
        server.EndPoint.Returns(new System.Net.DnsEndPoint("denied", 6379));
        var denied = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to run the 'role' command");
        server.RoleAsync().Returns(Task.FromException<Role>(denied));
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(kit.DstMux, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetServers) ? new[] { server } : InterceptingProxy.Proceed);
        var dst = InterceptingProxy.Wrap(kit.DstDb, (method, _) =>
            method.Name == "get_Multiplexer" ? mux : InterceptingProxy.Proceed);
        await using var conns = new SideConnections(kit.SrcDb, dst, kit.Options);
        var sequence = new InstanceTransitionSequence(kit.Placement, conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, kit.Time, replicas: TwoServerKit.UnconfirmedModes());

        var result = await sequence.DstPreflightAsync(kit.Group, TestContext.Current.CancellationToken);

        result.Ok.Should().Be(allowed);
        if (!allowed)
        {
            result.Failures.Should().Contain(f => f.Code == KeyMoveGateIds.DstReplicaUnhealthy && f.Detail.Contains("denied", StringComparison.Ordinal));
        }
    }

    [Fact]
    public async Task A_disconnected_dst_primary_blocks_the_first_src_write_even_when_the_state_is_reachable()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var disconnected = Substitute.For<IServer>();
        disconnected.EndPoint.Returns(new System.Net.DnsEndPoint("unreachable", 6379));
        var servers = kit.DstMux.GetServers().Append(disconnected).ToArray();
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(kit.DstMux, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetServers) ? servers : InterceptingProxy.Proceed);
        var dst = InterceptingProxy.Wrap(kit.DstDb, (method, _) =>
            method.Name == "get_Multiplexer" ? mux : InterceptingProxy.Proceed);
        await using var conns = new SideConnections(kit.SrcDb, dst, kit.Options);
        var sequence = new InstanceTransitionSequence(kit.Placement, conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, kit.Time);

        var target = TwoServerKit.Target(seeded);
        var result = await sequence.RunAsync(kit.Group, StateExpectation.Holding(seeded.Ep, seeded.Id, 1), target, await kit.ApproveAsync(seeded, target), TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Contain("dst_preflight").And.Contain("unreachable");
        kit.Trace.Should().NotContain("src:ctlsync");
    }

    [Fact]
    public async Task A_dst_repair_that_does_not_confirm_before_the_marker_stops_the_transition_even_though_a_master_read_shows_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.OnExec = exec =>
        {
            if (exec == "src:ctlsync")
            {
                // The Dst record is lost after its write: barrier 1 finds it missing and repairs it.
                kit.RawDst.KeyDelete(kit.DstRecord);
            }
        };
        var repair = new TwoServerKit.Cut(RecordSide.Dst, "CTLSYNC", TwoServerKit.CutMode.Lost, times: 1, skip: 1);
        kit.Cuts.Add(repair);

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        repair.Fired.Should().Be(1);
        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.RecordAsync(RecordSide.Dst)).Should().ContainKey("id", "the repair applied, so the next master read would show it");
        kit.Trace.Should().NotContain("dst:cmt", "the marker is never written on an unconfirmed repair");
        kit.Reports.Should().Contain(r => r.Kind == "barrier_stuck" && r.Detail.Contains("repair", StringComparison.Ordinal));
    }

    [Fact]
    public async Task The_dst_preflight_runs_again_before_a_src_repair_and_a_failure_writes_nothing_to_the_src()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.OnVerify = read =>
        {
            if (read == 1)
            {
                // Both records are lost after their writes, so barrier 1 repairs the Dst first and the Src last.
                kit.RawDst.KeyDelete(kit.DstRecord);
                kit.RawSrc.KeyDelete(kit.SrcRecord);
            }
        };
        var dstRepairs = 0;
        kit.OnExec = exec =>
        {
            if (exec == "dst:ctlsync" && ++dstRepairs == 2)
            {
                // The Dst repair is on its way: the state the preflight reads goes away with it.
                kit.RawDst.KeyDelete(kit.StateKey);
            }
        };

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Contain("dst_preflight");
        kit.Trace.Count(t => t == "src:ctlsync").Should().Be(1, "the Src repair was never sent");
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeFalse();
    }

    [Fact]
    public async Task A_durable_write_that_never_applies_is_not_completed_and_a_resume_completes_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded));

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse("nothing was written");

        cut.Lift();
        (await kit.ResumeAsync(kit.Group, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_durable_write_that_applied_with_a_lost_reply_is_read_back_with_its_release_certificate_and_completes_as_wait_skipped()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Lost));

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded), new SequenceOptions(Release: "cert-1"));

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        result.WaitSkipped.Should().BeTrue("the write is proven by the read-back, not by a WAIT");
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.Release.Should().Be("cert-1");
    }

    [Fact]
    public async Task A_resume_starts_past_the_stored_commit_marker_so_an_unconfirmed_write_is_skipped_not_stuck()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstReplicaFree: false));
        kit.HideReplicas();
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var stop = new SequenceOptions(SkipBarriers: true, BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        (await kit.RunAsync(seeded, target, stop)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CommitBegun, target.Id);

        var result = await kit.ResumeAsync(kit.Group, null, CancellationToken.None);

        result.Outcome.Should().Be(TransitionOutcome.Completed, "the identity crossed the no-abandon boundary, so completion never waits for a replica");
        result.WaitSkipped.Should().BeTrue();
        kit.Reports.Should().Contain(r => r.Kind == "wait_skipped");
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    private static SequenceOptions Leased(LeaderLease lease) => new(HoldsLease: () => lease.HoldsLease, Fence: lease.Fence);
}
