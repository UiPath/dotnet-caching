using System.Net;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

public class RedisConnectorStaleEndpointTests
{
    private static readonly DnsEndPoint Seed = new("redis.example.net", 10000);
    private static readonly IPEndPoint Live = new(IPAddress.Parse("4.195.18.22"), 8500);
    private static readonly IPEndPoint Retired = new(IPAddress.Parse("4.195.18.22"), 8502);

    [Fact]
    public async Task Scan_ForcesReconnect_WhenDiscoveredEndpointLeftClusterAndStayedDownPastThreshold()
    {
        var h = new Harness();

        await h.ScanTwiceAcrossThresholdAsync();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Telemetry.Exceptions.Should().BeEmpty();
        await h.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Timer_DrivesTheScan_ThroughTheInjectedClock()
    {
        var h = new Harness(timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        h.Clock.Advance(TimeSpan.FromMinutes(5)); // first tick at 30 s records the outage; 4.5 min later it is not yet overdue
        h.Factory.CreateCount.Should().Be(1);
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_DoesNothing_BeforeThreshold()
    {
        var h = new Harness();
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        await h.Connector.ScanStaleEndpointsAsync();
        h.Clock.Advance(TimeSpan.FromMinutes(4));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Events.Should().BeEmpty();
        await h.Multiplexer.DidNotReceive().ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_ReportsAStillListedMemberOnce_AndAsksAgainOnlyAfterTheThreshold()
    {
        var h = new Harness(retiredIsMember: true);

        await h.ScanTwiceAcrossThresholdAsync();
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember");
        for (var i = 0; i < 4; i++)
        {
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync();
        }
        await h.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());

        h.Clock.Advance(TimeSpan.FromMinutes(3));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember");
        h.Telemetry.Exceptions.Should().BeEmpty();
        await h.Multiplexer.Received(2).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_ForgetsAConfirmedMember_OnceItReconnects()
    {
        var h = new Harness(retiredIsMember: true);

        await h.ScanTwiceAcrossThresholdAsync();
        h.RetiredServer.IsConnected.Returns(true);
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();
        h.RetiredServer.IsConnected.Returns(false);
        await h.ScanTwiceAcrossThresholdAsync();

        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember", "Redis.StaleEndpointStillAMember");
        await h.Multiplexer.Received(2).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_ReconnectsAfterAll_WhenAConfirmedMemberIsLaterRemoved()
    {
        var h = new Harness(retiredIsMember: true);

        await h.ScanTwiceAcrossThresholdAsync();
        h.Topology.Members = [Live];
        h.Clock.Advance(TimeSpan.FromMinutes(5));
        await h.Connector.ScanStaleEndpointsAsync();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember", "Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_IgnoresConfiguredEndpoints()
    {
        var h = new Harness(retiredIsConfigured: true);

        await h.ScanTwiceAcrossThresholdAsync();

        h.Factory.CreateCount.Should().Be(1);
        await h.Multiplexer.DidNotReceive().ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_refused_member_report_does_not_back_off_the_next_scan()
    {
        // Thrown into the scan's catch, a refusal would count as a failed scan and skip the next one.
        var h = new Harness(retiredIsMember: true);
        h.Telemetry.Refuse = "Redis.StaleEndpointStillAMember";
        await h.ScanTwiceAcrossThresholdAsync();

        h.Clock.Advance(TimeSpan.FromMinutes(5));
        await h.Connector.ScanStaleEndpointsAsync();

        await h.Multiplexer.Received(2).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_DisablesItself_OnlyAfterANodeKeepsReportingNoConfiguration()
    {
        var h = new Harness(clusterConfigurationKnown: false);

        await h.ScanTwiceAcrossThresholdAsync();
        for (var refreshes = 1; refreshes < RedisConnector.NullTopologyRefreshLimit; refreshes++)
        {
            h.Telemetry.Events.Should().BeEmpty();
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync();
        }
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointScanDisabled");
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Exceptions.Should().BeEmpty();
        await h.Multiplexer.Received(RedisConnector.NullTopologyRefreshLimit).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Timer_StopsFiring_OnceTheScanIsDisabled()
    {
        var h = new Harness(clusterConfigurationKnown: false, timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        h.Clock.Advance(TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(30) * RedisConnector.NullTopologyRefreshLimit); // the first refresh is at 5:30, one more per tick
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointScanDisabled");
        h.Clock.Advance(TimeSpan.FromMinutes(10));

        h.Factory.CreateCount.Should().Be(1);
        await h.Multiplexer.Received(RedisConnector.NullTopologyRefreshLimit).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_RetriesNextInterval_WhenTheRefreshWasSkipped()
    {
        var h = new Harness();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => Task.FromResult(false), _ => h.Topology.Refreshed());

        await h.ScanTwiceAcrossThresholdAsync();
        h.Topology.Reads.Should().Be(0);
        h.Telemetry.Events.Should().BeEmpty();

        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Telemetry.Exceptions.Should().BeEmpty();
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_DoesNotJudge_WhenOnlyDiscoveredNodesAreConnected()
    {
        var h = new Harness(connectedNodeIsConfigured: false);

        await h.ScanTwiceAcrossThresholdAsync();
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Topology.Reads.Should().Be(0);
        h.Telemetry.Events.Should().BeEmpty();
        h.Telemetry.Exceptions.Should().BeEmpty();
        await h.Multiplexer.DidNotReceive().ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_DoesNotJudge_UntilTheRefreshReplacesTheConfiguration()
    {
        var h = new Harness();
        h.Topology.RefreshLands = false;

        await h.ScanTwiceAcrossThresholdAsync();
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Topology.Reads.Should().Be(0);
        h.Telemetry.Events.Should().BeEmpty();
        h.Telemetry.Exceptions.Should().BeEmpty();
        await h.Multiplexer.Received(2).ConfigureAsync(Arg.Any<TextWriter?>());

        h.Topology.RefreshLands = true;
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_DoesNotJudge_WhenTheRefreshedNodeDroppedAfterInstallingATopology()
    {
        var h = new Harness();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(async _ =>
        {
            await h.Topology.Refreshed();
            h.LiveServer.IsConnected.Returns(false);
            return true;
        });

        await h.ScanTwiceAcrossThresholdAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Topology.Reads.Should().Be(0);
        h.Telemetry.Events.Should().BeEmpty();
        h.Telemetry.Exceptions.Should().BeEmpty();
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_StartsTheNullStreakOver_OnARebuiltMultiplexer()
    {
        var h = new Harness(clusterConfigurationKnown: false);
        h.Replacement.GetEndPoints(true).Returns([Seed]);
        h.Replacement.GetServers().Returns([h.LiveServer, h.RetiredServer]);
        h.Replacement.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => h.Topology.Refreshed());

        await h.ScanTwiceAcrossThresholdAsync();
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync(); // two null refreshes on the first multiplexer
        h.Connector.ForceReconnect();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);
        await h.Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);
        await h.Connector.ScanStaleEndpointsAsync();

        for (var refreshes = 1; refreshes < RedisConnector.NullTopologyRefreshLimit; refreshes++)
        {
            h.Telemetry.Events.Should().Equal("Redis.ForcedReconnect");
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync();
        }

        h.Telemetry.Events.Should().Equal("Redis.ForcedReconnect", "Redis.StaleEndpointScanDisabled");
        await h.Replacement.Received(RedisConnector.NullTopologyRefreshLimit).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_BacksOffExponentially_WhileTheRefreshKeepsFailing_AndRecovers()
    {
        var h = new Harness();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns<Task<bool>>(_ => throw new RedisTimeoutException(CommandFlags.None, "slow", CommandStatus.Unknown));

        await h.ScanTwiceAcrossThresholdAsync(); // attempt 1; the next two intervals are skipped
        for (var i = 0; i < 11; i++)
        {
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync(); // attempts 2 and 3 land after 2 and then 4 skipped intervals
        }

        h.Telemetry.Exceptions.Should().HaveCount(3).And.AllBeOfType<RedisTimeoutException>();
        await h.Multiplexer.Received(3).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Telemetry.Events.Should().BeEmpty();

        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => h.Topology.Refreshed());
        for (var i = 0; i < 8 && !h.Telemetry.Events.Contains("Redis.StaleEndpointDetected"); i++)
        {
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync(); // the remaining skipped intervals run out, then the refresh lands; the event is recorded before the rebuild is queued
        }
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_ResetsTheBackoff_AfterARefreshSucceeds()
    {
        var h = new Harness(retiredIsMember: true);
        var fail = true;
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => fail ? throw new RedisTimeoutException(CommandFlags.None, "slow", CommandStatus.Unknown) : h.Topology.Refreshed());

        await h.ScanTwiceAcrossThresholdAsync(); // fails once, skips two intervals
        fail = false;
        for (var i = 0; i < 3; i++)
        {
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync();
        }
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember");

        fail = true;
        h.Clock.Advance(TimeSpan.FromMinutes(5));
        await h.Connector.ScanStaleEndpointsAsync(); // no skip left over from the earlier failure
        h.Telemetry.Exceptions.Should().HaveCount(2);
        h.Clock.Advance(TimeSpan.FromSeconds(30));
        await h.Connector.ScanStaleEndpointsAsync(); // skipped: the streak restarted at one failure
        h.Telemetry.Exceptions.Should().HaveCount(2);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_WaitsForAConnectedNode_BeforeJudgingTheConfiguration()
    {
        var h = new Harness(clusterConfigurationKnown: false);
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ =>
        {
            h.LiveServer.IsConnected.Returns(false); // the refresh itself dropped the last connection
            return Task.FromResult(true);
        });

        await h.ScanTwiceAcrossThresholdAsync();

        h.Telemetry.Events.Should().BeEmpty();
        h.Telemetry.Exceptions.Should().BeEmpty();
        h.Topology.Reads.Should().Be(0);

        h.LiveServer.IsConnected.Returns(true);
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => h.Topology.Refreshed());
        for (var refreshes = 0; refreshes < RedisConnector.NullTopologyRefreshLimit; refreshes++)
        {
            h.Clock.Advance(TimeSpan.FromSeconds(30));
            await h.Connector.ScanStaleEndpointsAsync();
        }

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointScanDisabled");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_RestartsTheClock_WhenEndpointReconnectsInBetween()
    {
        var h = new Harness();
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        await h.Connector.ScanStaleEndpointsAsync();
        h.RetiredServer.IsConnected.Returns(true);
        h.Clock.Advance(TimeSpan.FromMinutes(3));
        await h.Connector.ScanStaleEndpointsAsync();
        h.RetiredServer.IsConnected.Returns(false);
        h.Clock.Advance(TimeSpan.FromMinutes(3));
        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Events.Should().BeEmpty();
        h.Connector.Dispose();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Scan_DoesNotReconnectAgain_WhenMultiplexerWasSwappedDuringMembershipCheck(bool clusterConfigurationKnown)
    {
        var h = new Harness(clusterConfigurationKnown: clusterConfigurationKnown);
        var refresh = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(refresh.Task);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        await h.Connector.ScanStaleEndpointsAsync();
        h.Clock.Advance(TimeSpan.FromMinutes(5));

        var scan = h.Connector.ScanStaleEndpointsAsync();
        h.Connector.ForceReconnect();
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);
        await h.Topology.Refreshed();
        refresh.SetResult(true);
        await scan;

        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Events.Should().Equal("Redis.ForcedReconnect");
        h.Telemetry.Exceptions.Should().BeEmpty();
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_RetriesOnNextScan_WhenRebuildFails()
    {
        var h = new Harness(replacementAvailable: false);

        await h.ScanTwiceAcrossThresholdAsync();
        await h.Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);
        h.Factory.CreateCount.Should().Be(2);
        h.Telemetry.Exceptions.Should().ContainSingle();
        await h.Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);

        await h.Connector.ScanStaleEndpointsAsync();
        await h.Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);

        h.Factory.CreateCount.Should().Be(3);
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointDetected", "Redis.StaleEndpointDetected");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task Scan_IsNoOp_BeforeFirstConnect()
    {
        var h = new Harness();

        await h.Connector.ScanStaleEndpointsAsync();

        h.Factory.CreateCount.Should().Be(0);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_judges_a_departed_node_without_waiting_out_the_threshold()
    {
        var h = new Harness(timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);

        h.Telemetry.Events.Should().ContainInOrder("Redis.StaleEndpointDetected", "Redis.ForcedReconnect");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_leaves_a_node_the_cluster_still_lists()
    {
        var h = new Harness(retiredIsMember: true, timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1);

        h.Factory.CreateCount.Should().Be(1);
        h.Telemetry.Events.Should().Equal("Redis.StaleEndpointStillAMember");
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_re_asks_about_a_node_confirmed_moments_ago()
    {
        var h = new Harness(retiredIsMember: true, timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1); // still listed, so confirmed
        h.Topology.Members = [Live];
        h.Clock.Advance(TimeSpan.FromSeconds(31)); // past the quiet window of that refresh

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);

        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_its_own_scan_could_not_take_is_judged_by_the_next_one()
    {
        var h = new Harness(timerDriven: true);
        h.Topology.RefreshLands = false;
        var refresh = new TaskCompletionSource<bool>();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => refresh.Task, _ => h.Topology.Refreshed());
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1); // that scan now holds the guard
        h.Clock.Advance(TimeSpan.FromSeconds(31));

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime); // the scan this schedules finds the guard held
        h.Topology.RefreshLands = true;
        h.Topology.Members = [Live];
        refresh.SetResult(true);
        await h.AwaitScansAsync();
        h.Clock.Advance(TimeSpan.FromSeconds(30)); // the next interval, well inside the threshold

        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_judged_inconclusively_is_judged_again_next_interval()
    {
        var h = new Harness(timerDriven: true);
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => Task.FromResult(false), _ => h.Topology.Refreshed());
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime); // the refresh is skipped, so nothing was judged
        await h.WaitForRefreshesAsync(1);

        h.Clock.Advance(TimeSpan.FromSeconds(30)); // the next interval, well inside the threshold

        await h.OldDisposed.Task.WaitAsync(TestContext.Current.CancellationToken);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_whose_rebuild_failed_is_retried_next_interval()
    {
        var h = new Harness(replacementAvailable: false, timerDriven: true);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForCreatesAsync(2); // the rebuild fails

        h.Clock.Advance(TimeSpan.FromSeconds(30)); // the next interval, well inside the threshold

        await h.WaitForCreatesAsync(3);
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_burst_of_topology_changes_is_judged_once()
    {
        var h = new Harness(timerDriven: true);
        h.Topology.RefreshLands = false; // inconclusive, so every scan that got this far would refresh
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);

        h.RaiseConfigurationChanged();
        h.RaiseConfigurationChanged();
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1);
        await h.AwaitScansAsync();

        await h.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task The_scans_own_refresh_is_not_taken_for_a_topology_change()
    {
        // The client reports a reconfiguration on a worker, after ConfigureAsync has returned.
        var h = new Harness(timerDriven: true);
        h.Topology.RefreshLands = false;
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1);

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.AwaitScansAsync();

        await h.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_slow_refresh_is_still_not_taken_for_a_topology_change()
    {
        var h = new Harness(timerDriven: true);
        var refresh = new TaskCompletionSource<bool>();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(refresh.Task);
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1);
        h.Clock.Advance(TimeSpan.FromSeconds(31)); // longer than the window opened before the refresh
        refresh.SetResult(true);
        await h.AwaitScansAsync();

        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.AwaitScansAsync();

        await h.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_topology_change_after_the_quiet_window_is_judged_again()
    {
        var h = new Harness(timerDriven: true);
        h.Topology.RefreshLands = false;
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);
        await h.WaitForRefreshesAsync(1);

        h.Clock.Advance(TimeSpan.FromSeconds(31));
        h.RaiseConfigurationChanged();
        h.Clock.Advance(RedisConnector.TopologyChangeSettleTime);

        await h.WaitForRefreshesAsync(2);
        h.Connector.Dispose();
    }

    [Fact]
    public void FormatEndPoint_MatchesClusterNodesAddressShape()
    {
        RedisConnector.FormatEndPoint(Live).Should().Be("4.195.18.22:8500");
        RedisConnector.FormatEndPoint(Seed).Should().Be("redis.example.net:10000");
    }

    [Fact]
    public async Task A_configuration_refresh_returns_only_what_it_read_anew_from_connected_servers()
    {
        var h = new Harness();
        var kept = new object();
        var reread = new object();
        var joining = new object();
        var down = new object();
        var joined = Substitute.For<IServer>();
        joined.EndPoint.Returns(new IPEndPoint(IPAddress.Loopback, 8504));
        joined.IsConnected.Returns(true);
        var unchanged = Substitute.For<IServer>();
        unchanged.EndPoint.Returns(new IPEndPoint(IPAddress.Loopback, 8505));
        unchanged.IsConnected.Returns(true);
        var back = Substitute.For<IServer>();
        back.EndPoint.Returns(new IPEndPoint(IPAddress.Loopback, 8506));
        List<IServer> servers = [h.LiveServer, unchanged, h.RetiredServer, back];
        h.Multiplexer.GetServers().Returns(_ => [.. servers]);
        h.Topology.PerServer = new() { [h.LiveServer] = new object(), [unchanged] = kept, [h.RetiredServer] = new object(), [back] = new object() };
        var before = h.Topology.PerServer.ToDictionary(static held => held.Key.EndPoint, static held => held.Value);
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ =>
        {
            servers.Add(joined);
            back.IsConnected.Returns(true);
            h.Topology.PerServer[h.LiveServer] = reread;
            h.Topology.PerServer[joined] = joining;
            h.Topology.PerServer[h.RetiredServer] = down;
            return Task.FromResult(true);
        });

        var fresh = await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);

        fresh.Read.Should().Equal(reread, joining);
        fresh.Held.Should().BeEquivalentTo(before, static options => options.ComparingByValue<object>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_configuration_refresh_that_could_not_run_returns_nothing()
    {
        var h = new Harness();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(async _ =>
        {
            await h.Topology.Refreshed();
            return false;
        });

        (await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer)).Read.Should().BeEmpty();

        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_configuration_refresh_leaves_the_scans_count_of_missing_configurations_alone()
    {
        var h = new Harness(clusterConfigurationKnown: false);

        (await h.Connector.RefreshClusterMembershipAsync(h.Multiplexer)).Conclusive.Should().BeFalse();
        await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        (await h.Connector.RefreshClusterMembershipAsync(h.Multiplexer)).Conclusive.Should().BeFalse();
        await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        (await h.Connector.RefreshClusterMembershipAsync(h.Multiplexer)).Conclusive.Should().BeTrue();

        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_configuration_refresh_is_not_taken_for_a_topology_change()
    {
        var h = new Harness(timerDriven: true); // the change handler is only attached with stale endpoint detection on
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        var idle = h.Connector.TopologyScan;
        var during = idle;
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ =>
        {
            h.RaiseConfigurationChanged();
            during = h.Connector.TopologyScan;
            h.Clock.Advance(TimeSpan.FromMinutes(1)); // past the quiet period the refresh opened before it started
            return h.Topology.Refreshed();
        });

        await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        h.RaiseConfigurationChanged();

        during.Should().BeSameAs(idle);
        h.Connector.TopologyScan.Should().BeSameAs(idle);
        h.Connector.Dispose();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_finished_configuration_refresh_is_not_handed_out_again(bool failed)
    {
        var h = new Harness();
        if (failed)
        {
            h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(Task.FromException<bool>(new ObjectDisposedException("multiplexer")));
        }

        for (var i = 0; i < 2; i++)
        {
            var refresh = async () => await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
            if (failed)
            {
                await refresh.Should().ThrowAsync<ObjectDisposedException>();
            }
            else
            {
                await refresh();
            }
        }

        await h.Multiplexer.Received(2).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Fact]
    public async Task A_running_configuration_refresh_is_not_shared_across_multiplexers()
    {
        var h = new Harness();
        var pending = new TaskCompletionSource<bool>();
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(pending.Task);
        h.Replacement.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(pending.Task);

        var first = h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        var second = h.Connector.RefreshClusterConfigurationsAsync(h.Replacement);
        pending.SetResult(true);
        await Task.WhenAll(first, second);

        await h.Replacement.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
        h.Connector.Dispose();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_configuration_refresh_that_could_not_run_leaves_the_quiet_period_as_it_was(bool alreadyQuiet)
    {
        var h = new Harness(timerDriven: true); // the change handler is only attached with stale endpoint detection on
        await h.Connector.ConnectAsync(TestContext.Current.CancellationToken);
        if (alreadyQuiet)
        {
            await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        }

        var idle = h.Connector.TopologyScan;
        h.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(Task.FromResult(false));
        await h.Connector.RefreshClusterConfigurationsAsync(h.Multiplexer);
        h.RaiseConfigurationChanged();

        ReferenceEquals(h.Connector.TopologyScan, idle).Should().Be(alreadyQuiet);
        h.Connector.Dispose();
    }

    private sealed class AdvancingTimeProvider : TimeProvider
    {
        private readonly List<FakeTimer> _timers = [];
        private DateTimeOffset _now = new(2026, 9, 3, 23, 36, 0, TimeSpan.Zero);
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow() => _now;
        public override long GetTimestamp() => _now.UtcTicks;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new FakeTimer(callback, state, _now + dueTime, period);
            _timers.Add(timer);
            return timer;
        }

        public void Advance(TimeSpan by)
        {
            var target = _now + by;
            while (_timers.Where(t => t.Due <= target).MinBy(t => t.Due) is { } next)
            {
                _now = next.Due!.Value;
                next.Fire();
            }
            _now = target;
        }

        private sealed class FakeTimer(TimerCallback callback, object? state, DateTimeOffset due, TimeSpan period) : ITimer
        {
            public DateTimeOffset? Due { get; private set; } = due;

            public void Fire()
            {
                Due = period > TimeSpan.Zero ? Due + period : null;
                callback(state);
            }

            public bool Change(TimeSpan dueTime, TimeSpan period) => false;
            public void Dispose() => Due = null;
            public ValueTask DisposeAsync()
            {
                Due = null;
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class SequenceFactory(params IConnectionMultiplexer[] multiplexers) : IConnectionMultiplexerFactory
    {
        private readonly Queue<IConnectionMultiplexer> _multiplexers = new(multiplexers);
        public int CreateCount { get; private set; }
        public ValueTask<IConnectionMultiplexer> CreateAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default)
        {
            CreateCount++;
            return new ValueTask<IConnectionMultiplexer>(_multiplexers.Dequeue());
        }
    }

    private sealed class RecordingTelemetry : ICachingTelemetryProvider
    {
        public List<string> Events { get; } = [];
        public List<Exception> Exceptions { get; } = [];
        public string? Refuse { get; set; }
        public void TrackException(Exception ex, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default) => Exceptions.Add(ex);
        public void TrackEvent(string eventName, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
            if (eventName == Refuse)
            {
                throw new InvalidOperationException("telemetry sink refused");
            }

            Events.Add(eventName);
        }

        public void TrackDependency(string type, string target, string name, string data, DateTimeOffset startTime, TimeSpan duration, string resultCode, bool success, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        public void TrackMetric(string name, double value, TelemetryTags<string> properties = default)
        {
        }
    }

    private sealed class FakeTopology : IClusterTopologyReader
    {
        private object _configuration = new();

        public HashSet<EndPoint>? Members { get; set; }
        public bool RefreshLands { get; set; } = true;
        public int Reads { get; private set; }
        public Dictionary<IServer, object>? PerServer { get; set; }

        public object? GetConfiguration(IServer server)
        {
            if (PerServer is not null)
            {
                return PerServer.GetValueOrDefault(server);
            }

            return Members is null ? null : _configuration;
        }

        public IReadOnlyList<SlotRangeOwner> GetSlotRanges(object configuration) => [];

        public HashSet<EndPoint> GetMembers(object configuration)
        {
            Reads++;
            return Members!;
        }

        public Task<bool> Refreshed()
        {
            if (RefreshLands)
            {
                _configuration = new();
            }

            return Task.FromResult(true);
        }
    }

    private sealed class Harness
    {
        private readonly List<Task> _scans = [];
        private readonly System.Threading.Channels.Channel<bool> _refreshes = System.Threading.Channels.Channel.CreateUnbounded<bool>();

        public Harness(bool retiredIsMember = false, bool clusterConfigurationKnown = true, bool retiredIsConfigured = false, bool replacementAvailable = true, bool timerDriven = false, bool connectedNodeIsConfigured = true)
        {
            LiveServer = Server(connectedNodeIsConfigured ? Seed : Live, connected: true); // only the configured endpoints are re-handshaked by the refresh
            if (clusterConfigurationKnown)
            {
                Topology.Members = retiredIsMember ? [Live, Retired] : [Live];
            }
            else
            {
                Topology.Members = null;
            }

            Multiplexer.GetEndPoints(true).Returns(retiredIsConfigured ? [Seed, Retired] : [Seed]);
            Multiplexer.GetServers().Returns([LiveServer, RetiredServer]);
            Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ => Topology.Refreshed());
            Multiplexer.When(m => m.ConfigureAsync(Arg.Any<TextWriter?>())).Do(_ => _refreshes.Writer.TryWrite(true));
            Multiplexer.CloseAsync(Arg.Any<bool>()).Returns(Task.CompletedTask);
            Multiplexer.When(m => m.Dispose()).Do(_ => OldDisposed.TrySetResult());

            Factory = replacementAvailable ? new SequenceFactory(Multiplexer, Replacement) : new SequenceFactory(Multiplexer);
            var options = Options.Create(new RedisConnectionOptions
            {
                ConnectionString = "redis.example.net:10000",
                EnableHangDetection = false,
                EnableStaleEndpointDetection = timerDriven, // otherwise the test calls the scan itself
                StaleEndpointThreshold = TimeSpan.FromMinutes(5),
                StaleEndpointScanInterval = TimeSpan.FromSeconds(30),
            });
            var optionsProvider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
            Connector = new RedisConnector(Telemetry, optionsProvider, Factory, options, configurators: null, clock: Clock, topologyReader: Topology);
        }
        public AdvancingTimeProvider Clock { get; } = new();
        public RecordingTelemetry Telemetry { get; } = new();
        public IConnectionMultiplexer Multiplexer { get; } = Substitute.For<IConnectionMultiplexer>();
        public IConnectionMultiplexer Replacement { get; } = Substitute.For<IConnectionMultiplexer>();
        public IServer LiveServer { get; }
        public IServer RetiredServer { get; } = Server(Retired, connected: false);
        public FakeTopology Topology { get; } = new();
        public SequenceFactory Factory { get; }
        public RedisConnector Connector { get; }
        public TaskCompletionSource OldDisposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void RaiseConfigurationChanged()
        {
            Multiplexer.ConfigurationChanged += Raise.EventWith(Multiplexer, new EndPointEventArgs(Multiplexer, Seed));
            _scans.Add(Connector.TopologyScan);
        }

        public Task AwaitScansAsync() => Task.WhenAll(_scans);

        public async Task WaitForRefreshesAsync(int count)
        {
            bool Reached() => Multiplexer.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IConnectionMultiplexer.ConfigureAsync)) >= count;
            while (!Reached())
            {
                await _refreshes.Reader.ReadAsync(TestContext.Current.CancellationToken);
            }

            Reached().Should().BeTrue($"{count} membership refresh(es) should have run");
        }

        public async Task WaitForCreatesAsync(int count)
        {
            // A rebuild runs on the pool and clears its guard after the attempt, so wait for both.
            await AwaitScansAsync();
            await Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);

            Factory.CreateCount.Should().BeGreaterThanOrEqualTo(count);
            await Connector.ReconnectTask.WaitAsync(TestContext.Current.CancellationToken);
        }

        public async Task ScanTwiceAcrossThresholdAsync()
        {
            await Connector.ConnectAsync(TestContext.Current.CancellationToken);
            await Connector.ScanStaleEndpointsAsync();
            Clock.Advance(TimeSpan.FromMinutes(5));
            await Connector.ScanStaleEndpointsAsync();
        }

        private static IServer Server(EndPoint endPoint, bool connected)
        {
            var server = Substitute.For<IServer>();
            server.EndPoint.Returns(endPoint);
            server.IsConnected.Returns(connected);
            return server;
        }
    }
}
