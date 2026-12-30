using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class InfoHealthTests(RedisFixture fixture)
{
    private const string LinkReason = "link";
    private const string RedPause = "red";
    private const string CategoryTrait = "Category";
    private const string IntegrationCategory = "Integration";

    private const string IntegrationDisabled = "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.";
    private const string NoEvictionPolicy = "noeviction";
    private const string ReplicaOffsetField = "slave_repl_offset";

    private static readonly DateTimeOffset Start = new(2026, 3, 4, 12, 0, 0, TimeSpan.Zero);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string PrimaryText => "# Server\r\nredis_version:7.2.4\r\n# Memory\r\nused_memory:1048576\r\nmaxmemory:0\r\nmaxmemory_policy:allkeys-lru\r\n# Stats\r\nevicted_keys:0\r\n# Replication\r\nrole:master\r\nmaster_repl_offset:900\r\n# CPU\r\nused_cpu_sys:1.50\r\nused_cpu_user:2.25\r\n";

    private static string ReplicaText => "# Server\r\nredis_version:7.2.4\r\n# Memory\r\nused_memory:1048576\r\nmaxmemory:2097152\r\nmaxmemory_policy:noeviction\r\n# Stats\r\nevicted_keys:12\r\n# Replication\r\nrole:slave\r\nmaster_link_status:down\r\nslave_repl_offset:400\r\n# CPU\r\nused_cpu_sys:1.50\r\nused_cpu_user:2.25\r\n";

    // The two managed services leave fields out: one the replication offset, the other the memory limit.
    private static string NoOffsetText => "# Server\r\nredis_version:6.0.14\r\n# Memory\r\nused_memory:119344032\r\nmaxmemory:1100000000\r\nmaxmemory_policy:volatile-lru\r\n# Stats\r\nevicted_keys:425419\r\n# Replication\r\nrole:master\r\n# CPU\r\nused_cpu_sys:5447.937500\r\nused_cpu_user:8098.359375\r\n";

    private static string NoLimitText => "# Server\r\nredis_version:7.4.3\r\n# Memory\r\nused_memory:222154480\r\nmaxmemory_policy:volatile-lru\r\n# Stats\r\nevicted_keys:0\r\n# Replication\r\nrole:master\r\nconnected_slaves:1\r\nmaster_repl_offset:0\r\n# CPU\r\nused_cpu_sys:0.00\r\nused_cpu_user:0.00\r\n";

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task INFO_of_a_real_primary_and_replica_is_parsed_and_the_replication_lag_is_computed()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        var replica = Environment.GetEnvironmentVariable("CLAIM_REPLICA_CONNECTION_STRING");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(replica), "Set CLAIM_REPLICA_CONNECTION_STRING to run.");
        await using var both = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},{replica},allowAdmin=true");
        var unit = (await new MultiplexerScanUnits(() => both).ListAsync(Ct)).Single();

        var primary = NodeInfo.Parse(unit.Id, false, (await unit.Primary.ExecuteAsync("INFO").WaitAsync(Ct)).ToString());
        var follower = NodeInfo.Parse(unit.Id, true, (await unit.Replica!.ExecuteAsync("INFO").WaitAsync(Ct)).ToString());

        primary.UsedMemory.Should().BeGreaterThan(0);
        primary.Policy.Should().NotBeNullOrEmpty();
        primary.CpuSeconds.Should().BeGreaterThan(0);
        primary.ReplOffset.Should().BeGreaterThan(0);
        primary.LinkUp.Should().BeNull();
        follower.IsReplica.Should().BeTrue();
        follower.LinkUp.Should().BeTrue();
        follower.ReplOffset.Should().BeGreaterThan(0);

        var watch = RedisInfoWatch.Over(new MultiplexerScanUnits(() => both), new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), new ManualTimeProvider(Start));
        var reading = await watch.ReadAsync(Ct);

        reading.Loads.Should().HaveCount(2);
        var load = reading.Loads.Single(l => l.IsReplica);
        load.LinkDown.Should().BeFalse();
        load.LagBytes.Should().NotBeNull().And.BeGreaterThanOrEqualTo(0);
        reading.Loads.Single(l => !l.IsReplica).LagBytes.Should().BeNull();
    }

    [Fact]
    public void INFO_text_is_read_field_by_field()
    {
        var info = NodeInfo.Parse("u", true, ReplicaText);

        info.Should().Be(new NodeInfo("u", true, 1048576, 2097152, NoEvictionPolicy, 12, 3.75, 400, false));
        NodeInfo.Parse("u", false, PrimaryText).Should().Be(new NodeInfo("u", false, 1048576, 0, "allkeys-lru", 0, 3.75, 900, null));
    }

    [Fact]
    public void INFO_of_a_service_that_leaves_a_field_out_is_read()
    {
        NodeInfo.Parse("u", false, NoOffsetText).Should().Be(new NodeInfo("u", false, 119344032, 1100000000, "volatile-lru", 425419, 5447.9375 + 8098.359375, null, null));
        NodeInfo.Parse("u", false, NoLimitText).Should().Be(new NodeInfo("u", false, 222154480, 0, "volatile-lru", 0, 0, 0, null));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_service_that_leaves_a_field_out_does_not_pause_the_mover(bool noOffset)
    {
        var rig = new Rig { Read = () => [NodeInfo.Parse("u", false, noOffset ? NoOffsetText : NoLimitText)] };
        var rate = new AimdMoveRate(rig.Health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rig.Time, rig.Latency);

        (await rate.PauseReasonAsync("u", Ct)).Should().BeNull();
        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be(KeyMoveHealthState.Green);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_maxmemory_that_is_zero_or_not_reported_is_no_ceiling(bool reported)
    {
        var info = NodeInfo.Parse("u", false, reported ? PrimaryText : Without(PrimaryText, "maxmemory"));

        info.MaxMemory.Should().Be(0);
        new MemoryRules().Evaluate([info with { UsedMemory = long.MaxValue / 2 }], TimeSpan.Zero, new KeyMoveMoverOptions()).Should().BeNull();
    }

    [Theory]
    [InlineData("used_memory", true)]
    [InlineData("maxmemory", false)]
    [InlineData("maxmemory_policy", true)]
    [InlineData("evicted_keys", true)]
    [InlineData("used_cpu_sys", true)]
    [InlineData("used_cpu_user", true)]
    [InlineData("master_repl_offset", false)]
    public void A_primary_INFO_without_a_required_field_throws_and_so_does_one_where_a_field_cannot_be_read(string field, bool required)
    {
        var missing = () => NodeInfo.Parse("u", false, Without(PrimaryText, field));
        var garbled = () => NodeInfo.Parse("u", false, Garble(PrimaryText, field));
        var empty = () => NodeInfo.Parse("u", false, PrimaryText.Replace(field + ":", field + ":\r\n#", StringComparison.Ordinal));

        if (required)
        {
            missing.Should().Throw<FormatException>().WithMessage("*" + field + "*");
        }
        else
        {
            missing.Should().NotThrow();
        }

        garbled.Should().Throw<FormatException>().WithMessage("*" + field + "*");
        empty.Should().Throw<FormatException>();
    }

    [Fact]
    public void A_replica_INFO_without_the_link_status_throws_and_an_empty_or_junk_reply_does_too()
    {
        var noLink = () => NodeInfo.Parse("u", true, Without(ReplicaText, "master_link_status"));
        var empty = () => NodeInfo.Parse("u", false, string.Empty);
        var junk = () => NodeInfo.Parse("u", false, "garbage\r\n");
        var negative = () => NodeInfo.Parse("u", false, Garble(PrimaryText, "used_memory", "-5"));

        noLink.Should().Throw<FormatException>().WithMessage("*master_link_status*");
        empty.Should().Throw<FormatException>();
        junk.Should().Throw<FormatException>();
        negative.Should().Throw<FormatException>();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task A_replication_offset_that_is_not_reported_on_either_side_leaves_the_lag_unjudged(bool primaryMissing, bool replicaMissing)
    {
        var rig = new Rig();
        var primary = primaryMissing ? Without(PrimaryText, "master_repl_offset") : PrimaryText;
        var replica = replicaMissing ? Without(UpReplicaText(100), ReplicaOffsetField) : UpReplicaText(100);
        rig.Read = () => [NodeInfo.Parse("u", false, primary), NodeInfo.Parse("u", true, replica, "r1")];
        var rate = new AimdMoveRate(rig.Health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rig.Time, rig.Latency);

        (await rate.PauseReasonAsync("u", Ct)).Should().BeNull();
        (await rig.Watch.ReadAsync(Ct)).Loads.Single(l => l.IsReplica).LagBytes.Should().BeNull();
    }

    [Theory]
    [InlineData("master_repl_offset", false)]
    [InlineData(ReplicaOffsetField, true)]
    public void A_malformed_replication_offset_throws_while_the_link_is_up(string field, bool replica)
    {
        var text = replica ? UpReplicaText(100) : PrimaryText;
        var garbled = () => NodeInfo.Parse("u", replica, Garble(text, field), "r1");

        garbled.Should().Throw<FormatException>().WithMessage("*" + field + "*");
        NodeInfo.Parse("u", true, Garble(ReplicaText, ReplicaOffsetField), "r1").ReplOffset.Should().BeNull("its link is down, which reads red on its own");
    }

    [Theory]
    [InlineData(0, 0, 0)]
    [InlineData(900, 900, 0)]
    [InlineData(900, 400, 500)]
    public async Task A_valid_offset_of_zero_is_a_lag_of_zero_and_a_positive_lag_is_its_difference(long primary, long replica, long lag)
    {
        var rig = new Rig
        {
            Read = () => [NodeInfo.Parse("u", false, PrimaryText.Replace("master_repl_offset:900", "master_repl_offset:" + primary, StringComparison.Ordinal)), NodeInfo.Parse("u", true, UpReplicaText(replica), "r1")],
        };

        var reading = await rig.Watch.ReadAsync(Ct);

        reading.Loads.Single(l => l.IsReplica).LagBytes.Should().Be(lag);
    }

    [Fact]
    public async Task A_reading_that_throws_reads_red_through_the_rate_and_never_green()
    {
        var rig = new Rig { Read = () => throw new FormatException("INFO of u has no used_memory.") };
        var rate = new AimdMoveRate(rig.Health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rig.Time, rig.Latency);

        (await rate.PauseReasonAsync("u", Ct)).Should().Be(RedPause);
    }

    [Fact]
    public async Task A_failed_read_is_kept_for_the_interval_so_INFO_runs_once_even_when_it_fails()
    {
        var rig = new Rig { Read = () => throw new FormatException("INFO of u has no used_memory.") };
        var rate = new AimdMoveRate(rig.Health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rig.Time, rig.Latency);

        for (var i = 0; i < 5; i++)
        {
            (await rate.PauseReasonAsync("u" + i, Ct)).Should().Be(RedPause);
        }

        var again = async () => await rig.Watch.ReadAsync(Ct);
        await again.Should().ThrowAsync<InvalidOperationException>();
        rig.Reads.Should().Be(1, "the health and the memory rules share the one failed read");
        rig.Time.Advance(TimeSpan.FromSeconds(10));
        await rate.PauseReasonAsync("u", Ct);
        rig.Reads.Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_malformed_reply_on_one_node_is_never_hidden_by_a_refusal_on_another(bool refusedFirst)
    {
        var refused = new ScanUnit("refused", RefusingNode(), null);
        var broken = new ScanUnit("broken", AnsweringNode("# Server\r\nredis_version:7.2.4\r\n"), null);
        var watch = RedisInfoWatch.Over(new ListedUnits(refusedFirst ? [refused, broken] : [broken, refused]), new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), new ManualTimeProvider(Start));

        var read = async () => await watch.ReadAsync(Ct);

        await read.Should().ThrowAsync<FormatException>();
    }

    [Fact]
    public async Task Every_node_refused_holds_the_start_rate_and_one_that_is_not_reads_red()
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var allRefused = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("a", RefusingNode(), null), new ScanUnit("b", RefusingNode(), null)]), options, time);
        var held = new AimdMoveRate(new RedisInfoHealthSource(allRefused, new MoverLatency(time), options), options, time);
        var broken = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("a", RefusingNode(), null), new ScanUnit("b", AnsweringNode("# Server\r\nredis_version:7.2.4\r\n"), null)]), options, time);
        var red = new AimdMoveRate(new RedisInfoHealthSource(broken, new MoverLatency(time), options), options, time);

        (await held.PauseReasonAsync("a", Ct)).Should().BeNull();
        held.HoldDetail("a").Should().Be(AimdMoveRate.AdminUnavailableDetail);
        (await red.PauseReasonAsync("a", Ct)).Should().Be(RedPause);
        red.HoldDetail("a").Should().BeNull("a failure that is no refusal is not hidden behind the hold");
    }

    [Theory]
    [InlineData("ceiling")]
    [InlineData("replica_down")]
    public async Task A_node_that_answered_red_is_judged_though_another_node_refuses_and_the_rate_does_not_hold(string cause)
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var answering = cause == "ceiling"
            ? new ScanUnit("b", AnsweringNode(PrimaryText.Replace("used_memory:1048576", "used_memory:96").Replace("maxmemory:0", "maxmemory:100")), null)
            : new ScanUnit("b", AnsweringNode(PrimaryText), AnsweringNode(ReplicaText));
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("a", RefusingNode(), null), answering]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        var pause = await rate.PauseReasonAsync("b", Ct);

        pause.Should().NotBeNull("the node that answered is red, whatever the other one refused");
        rate.HoldDetail("b").Should().Be(AimdMoveRate.PartialRefusalDetail, "the refusal is named, but it holds nothing");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_replica_that_the_ACL_denies_INFO_is_named_with_its_denial_and_not_blamed_on_admin_mode(bool primaryRed)
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var text = primaryRed ? PrimaryText.Replace("used_memory:1048576", "used_memory:96").Replace("maxmemory:0", "maxmemory:100") : PrimaryText;
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("b", AnsweringNode(text), DenyingNode())]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        await rate.PauseReasonAsync("b", Ct);

        var detail = rate.HoldDetail("b");
        detail.Should().Contain("replica b/replica of b").And.Contain("NOPERM").And.Contain("denies INFO");
        detail.Should().NotContain("allowAdmin=true or permission to run scripts");
        detail.Should().Contain(primaryRed ? "nodes that answered set the pace" : "holds its start rate");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_replica_whose_INFO_command_is_disabled_is_named_with_its_error_and_gets_no_ACL_advice(bool primaryRed)
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var text = primaryRed ? PrimaryText.Replace("used_memory:1048576", "used_memory:96").Replace("maxmemory:0", "maxmemory:100") : PrimaryText;
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("b", AnsweringNode(text), DisabledNode())]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        await rate.PauseReasonAsync("b", Ct);

        var detail = rate.HoldDetail("b");
        detail.Should().Contain("replica b/replica of b").And.Contain("unknown command").And.Contain("no permission fixes");
        detail.Should().NotContain("ACL user").And.NotContain("denies INFO").And.NotContain("allowAdmin=true or permission to run scripts");
        detail.Should().Contain(primaryRed ? "nodes that answered set the pace" : "holds its start rate");
    }

    [Theory]
    [InlineData("ERR NOPERM User x has no permissions to run the 'info' command", true)]
    [InlineData("ERR ACL failure in script: User x has no permissions to run the 'info' command", true)]
    [InlineData("ERR This Redis command is not allowed from script", null)]
    public async Task A_replica_gets_ACL_advice_for_any_permission_error_and_no_advice_for_a_refusal_that_is_neither_permission_nor_a_missing_command(string error, bool? acl)
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("b", AnsweringNode(PrimaryText), FailingNode(error))]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        await rate.PauseReasonAsync("b", Ct);

        var detail = rate.HoldDetail("b");
        detail.Should().Contain("replica b/replica of b").And.Contain(error);
        detail.Should().NotContain("no permission fixes");
        if (acl == true)
        {
            detail.Should().Contain("denies INFO").And.Contain("ACL user");
        }
        else
        {
            detail.Should().NotContain("ACL user").And.NotContain("denies INFO");
        }
    }

    [Fact]
    public async Task Nodes_that_answered_green_leave_the_refusal_to_hold_the_rate_at_its_start()
    {
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("a", RefusingNode(), null), new ScanUnit("b", AnsweringNode(PrimaryText), null)]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        (await rate.PauseReasonAsync("b", Ct)).Should().BeNull();

        rate.HoldDetail("b").Should().Be(AimdMoveRate.AdminUnavailableDetail);
    }

    [Fact]
    public async Task A_replica_that_is_named_but_not_connected_makes_the_unit_red_whichever_replica_it_is()
    {
        var rig = new Rig();
        var up = Node("u1", true, offset: 1_000);
        rig.Nodes = [Node("u1", false, offset: 1_000), up with { Node = "r1" }, NodeInfo.Down("u1", "r2")];

        var health = await rig.Health.GetHealthAsync(Ct);

        health.State.Should().Be(KeyMoveHealthState.Red);
        health.Reason.Should().Contain(LinkReason).And.Contain("u1");
        (await rig.Watch.ReadAsync(Ct)).Loads.Where(l => l.IsReplica).Should().HaveCount(2).And.Contain(l => l.LinkDown);
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_connection_without_admin_mode_reads_INFO_through_a_script_so_the_rate_ramps()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var plain = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var defaults = new KeyMoveMoverOptions();
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions { EvaluationInterval = TimeSpan.FromSeconds(1), IncreaseInterval = TimeSpan.FromSeconds(1) });
        var time = new ManualTimeProvider(Start);
        var watch = RedisInfoWatch.Over(new MultiplexerScanUnits(() => plain), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        (await watch.ReadAsync(Ct)).Loads.Should().NotBeEmpty("the script gave the text INFO gives");
        for (var i = 0; i < 4; i++)
        {
            (await rate.PauseReasonAsync("u", Ct)).Should().BeNull();
            rate.Observed("u", MoveResult.Done, TimeSpan.FromMilliseconds(1));
            time.Advance(TimeSpan.FromSeconds(2));
        }

        await rate.PauseReasonAsync("u", Ct);
        rate.RateOf("u").KeysPerSecond.Should().BeGreaterThan(defaults.StartKeysPerSecond, "the health is read as with admin mode, so the rate ramps");
        rate.HoldDetail("u").Should().BeNull();
    }

    [Fact]
    public async Task A_memory_ceiling_in_the_text_the_script_gives_pauses_the_unit_when_the_client_refuses_INFO()
    {
        // The server is faked, not lowered: the maxmemory of a real server is shared with every other test.
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisCommandException("This operation is not available unless admin mode is enabled: INFO")));
        server.ExecuteAsync("EVAL", Arg.Any<object[]>()).Returns(Task.FromResult(RedisResult.Create((RedisValue)PrimaryText.Replace("used_memory:1048576", "used_memory:96").Replace("maxmemory:0", "maxmemory:100"))));
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var watch = RedisInfoWatch.Over(new ListedUnits([new ScanUnit("a", server, null)]), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        (await rate.PauseReasonAsync("a", Ct)).Should().NotBeNull("a server at its memory ceiling pauses the mover, with no admin mode on the connection");
        rate.HoldDetail("a").Should().BeNull();
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_connection_without_admin_mode_that_may_not_run_scripts_holds_the_start_rate_without_pausing()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var denied = await NoScriptConnection.CreateAsync(fixture.ConnectionString);
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var time = new ManualTimeProvider(Start);
        var watch = RedisInfoWatch.Over(new MultiplexerScanUnits(() => denied.Connection), options, time);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(time), options), options, time);

        var read = async () => await watch.ReadAsync(Ct);

        var refused = (await read.Should().ThrowAsync<RedisCommandException>()).Which;
        RedisUtils.IsAdminModeRequired(refused).Should().BeTrue("the client refuses INFO and the server refuses the script, so the failure is the admin refusal");
        for (var i = 0; i < 3; i++)
        {
            // The watch keeps the failure for the interval and rethrows it wrapped, which the rate still knows for the refusal it is.
            (await rate.PauseReasonAsync("u", Ct)).Should().BeNull("a connection that may not read the health holds the start rate and pauses nothing");
            rate.Observed("u", MoveResult.Done, TimeSpan.FromMilliseconds(1));
            time.Advance(TimeSpan.FromSeconds(10));
        }

        rate.RateOf("u").Should().Be((new KeyMoveMoverOptions().StartKeysPerSecond, new KeyMoveMoverOptions().StartBytesPerSecond));
        rate.HoldDetail("u").Should().Be(AimdMoveRate.AdminUnavailableDetail);
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task The_health_parsed_from_the_script_is_the_health_parsed_from_INFO()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var plain = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        var viaInfo = (string)(await admin.GetServers().First(s => !s.IsReplica).ExecuteAsync("INFO").WaitAsync(Ct))!;
        var plainServer = plain.GetServers().First(s => !s.IsReplica);

        var viaScript = await ServerInfo.ReadAsync(plainServer, [], Ct);

        viaScript.Should().Contain("\r\n", "the script returns the text as INFO does, with its line ends");
        Fields(viaScript!).Except(Fields(viaInfo)).Should().BeEmpty("the script gives no field INFO does not");
        Fields(viaInfo).Except(Fields(viaScript!)).Should().BeEmpty("the script gives every field INFO does");
        NodeInfo.Parse("u", false, viaScript!).Should().BeEquivalentTo(
            NodeInfo.Parse("u", false, viaInfo),
            options => options.Excluding(n => n.UsedMemory).Excluding(n => n.CpuSeconds).Excluding(n => n.ReplOffset).Excluding(n => n.EvictedKeys));

        // Sections ask for the same text as INFO with them does.
        var memory = await ServerInfo.ReadAsync(plainServer, ["memory"], Ct);
        var memoryViaInfo = (string)(await admin.GetServers().First(s => !s.IsReplica).ExecuteAsync("INFO", "memory").WaitAsync(Ct))!;
        Fields(memory!).Except(Fields(memoryViaInfo)).Should().BeEmpty();
        Fields(memoryViaInfo).Except(Fields(memory!)).Should().BeEmpty();
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_unit_lists_every_replica_it_knows_and_one_that_is_down_makes_the_real_source_red()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        var replica = Environment.GetEnvironmentVariable("CLAIM_REPLICA_CONNECTION_STRING");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(replica), "Set CLAIM_REPLICA_CONNECTION_STRING to run.");
        await using var both = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},{replica},allowAdmin=true");
        var unit = (await new MultiplexerScanUnits(() => both).ListAsync(Ct)).Single();

        unit.Replicas.Should().ContainSingle().Which.Server.Should().NotBeNull();
        var withGhost = unit with { Replicas = [.. unit.Replicas, new ScanReplica("ghost:1", null)] };
        var watch = RedisInfoWatch.Over(new Listed(withGhost), new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), new ManualTimeProvider(Start));
        var source = new RedisInfoHealthSource(watch, new MoverLatency(new ManualTimeProvider(Start)), new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()));

        var health = await source.GetHealthAsync(Ct);

        health.State.Should().Be(KeyMoveHealthState.Red);
        health.Reason.Should().Contain(LinkReason);
    }

    [Fact]
    public async Task The_lag_is_the_primary_offset_less_the_replica_offset_and_never_negative()
    {
        var rig = new Rig { Nodes = [Node("u1", false, offset: 1_000), Node("u1", true, offset: 400)] };
        var first = await rig.Watch.ReadAsync(Ct);
        rig.Time.Advance(TimeSpan.FromSeconds(10));
        rig.Nodes = [Node("u1", false, offset: 1_000), Node("u1", true, offset: 1_200)];
        var second = await rig.Watch.ReadAsync(Ct);

        first.Loads.Single(l => l.IsReplica).LagBytes.Should().Be(600);
        second.Loads.Single(l => l.IsReplica).LagBytes.Should().Be(0);
    }

    [Fact]
    public async Task A_quiet_node_with_a_replica_close_behind_is_green()
    {
        var rig = new Rig();

        (await rig.HealthAsync([Node("u1", false, cpu: 0, offset: 1_000), Node("u1", true, cpu: 0, offset: 990)], [Node("u1", false, cpu: 1, offset: 2_000), Node("u1", true, cpu: 1, offset: 1_990)]))
            .State.Should().Be(KeyMoveHealthState.Green);
    }

    [Theory]
    [InlineData(5.0, (int)KeyMoveHealthState.Green)]
    [InlineData(7.0, (int)KeyMoveHealthState.Amber)]
    [InlineData(8.9, (int)KeyMoveHealthState.Amber)]
    [InlineData(9.0, (int)KeyMoveHealthState.Red)]
    public async Task Cpu_is_judged_by_the_change_between_two_readings_over_the_time_between_them(double seconds, int expected)
    {
        var rig = new Rig();

        // Seconds of cpu in the ten seconds between the readings: 7 is 70 percent, 9 is 90.
        var health = await rig.HealthAsync([Node("u1", false, cpu: 100)], [Node("u1", false, cpu: 100 + seconds)]);

        health.State.Should().Be((KeyMoveHealthState)expected);
        if ((KeyMoveHealthState)expected != KeyMoveHealthState.Green)
        {
            health.Reason.Should().Contain("cpu").And.Contain("u1");
        }
    }

    [Theory]
    [InlineData(100L, (int)KeyMoveHealthState.Green)]
    [InlineData(1024L * 1024, (int)KeyMoveHealthState.Amber)]
    [InlineData(32L * 1024 * 1024, (int)KeyMoveHealthState.Red)]
    public async Task Replication_lag_in_bytes_makes_amber_and_red(long lag, int expected)
    {
        var rig = new Rig();
        var nodes = new[] { Node("u1", false, offset: 100_000_000), Node("u1", true, offset: 100_000_000 - lag) };

        (await rig.HealthAsync(nodes, nodes)).State.Should().Be((KeyMoveHealthState)expected);
    }

    [Fact]
    public async Task A_replica_whose_link_is_down_is_red()
    {
        var rig = new Rig();
        var nodes = new[] { Node("u1", false), Node("u1", true, linkUp: false) };

        var health = await rig.HealthAsync(nodes, nodes);

        health.State.Should().Be(KeyMoveHealthState.Red);
        health.Reason.Should().Contain(LinkReason);
    }

    [Theory]
    [InlineData("evicted")]
    [InlineData("memory_ceiling")]
    [InlineData("memory_growth")]
    [InlineData(NoEvictionPolicy)]
    public async Task A_memory_rule_makes_the_health_red_with_its_reason(string rule)
    {
        var rig = new Rig();
        var calm = Node("u1", false, used: 100 * 1024 * 1024);
        NodeInfo hot = rule switch
        {
            "evicted" => Node("u1", false, evicted: 9, used: 100 * 1024 * 1024),
            "memory_growth" => Node("u1", false, used: 2000L * 1024 * 1024),
            "memory_ceiling" => Node("u1", false, used: 96, max: 100),
            _ => Node("u1", false, used: 96, max: 100, policy: NoEvictionPolicy),
        };

        var health = await rig.HealthAsync([calm], [hot]);

        health.State.Should().Be(KeyMoveHealthState.Red);
        health.Reason.Should().Contain(rule);
    }

    [Theory]
    [InlineData(100, (int)KeyMoveHealthState.Green)]
    [InlineData(300, (int)KeyMoveHealthState.Amber)]
    [InlineData(1500, (int)KeyMoveHealthState.Red)]
    public async Task The_movers_own_p99_makes_amber_and_red_but_only_from_enough_samples(int millis, int expected)
    {
        var rig = new Rig();
        for (var i = 0; i < MoverLatency.MinSamples - 1; i++)
        {
            rig.Latency.Record(TimeSpan.FromMilliseconds(millis));
        }

        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be(KeyMoveHealthState.Green, "too few samples say nothing");
        rig.Latency.Record(TimeSpan.FromMilliseconds(millis));
        rig.Time.Advance(TimeSpan.FromSeconds(10));

        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be((KeyMoveHealthState)expected);
    }

    [Fact]
    public async Task A_p99_that_turned_red_ends_when_its_samples_age_out_even_though_a_paused_mover_records_none()
    {
        var rig = new Rig();
        for (var i = 0; i < MoverLatency.MinSamples; i++)
        {
            rig.Latency.Record(TimeSpan.FromSeconds(3));
        }

        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be(KeyMoveHealthState.Red);

        // Paused: nothing is recorded. The clock passes the window.
        rig.Time.Advance(TimeSpan.FromSeconds(59));
        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be(KeyMoveHealthState.Red, "still inside the window");
        rig.Time.Advance(TimeSpan.FromSeconds(2));

        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be(KeyMoveHealthState.Green);
    }

    [Theory]
    [InlineData(0, (int)KeyMoveHealthState.Green)]
    [InlineData(1, (int)KeyMoveHealthState.Amber)]
    [InlineData(4, (int)KeyMoveHealthState.Amber)]
    [InlineData(5, (int)KeyMoveHealthState.Red)]
    public async Task Timeouts_since_the_last_reading_make_amber_and_red(int timeouts, int expected)
    {
        var rig = new Rig();
        for (var i = 0; i < timeouts; i++)
        {
            rig.Latency.RecordTimeout();
        }

        (await rig.Health.GetHealthAsync(Ct)).State.Should().Be((KeyMoveHealthState)expected);
    }

    private static string UpReplicaText(long offset) =>
        ReplicaText.Replace("master_link_status:down", "master_link_status:up", StringComparison.Ordinal).Replace("slave_repl_offset:400", "slave_repl_offset:" + offset, StringComparison.Ordinal);

    private static string Without(string text, string field) =>
        string.Join("\n", text.Split('\n').Where(l => !l.StartsWith(field + ":", StringComparison.Ordinal)));

    private static string Garble(string text, string field, string value = "not-a-number")
    {
        var replacement = field == "maxmemory_policy" ? string.Empty : value;
        return string.Join("\n", text.Split('\n').Select(l => l.StartsWith(field + ":", StringComparison.Ordinal) ? field + ":" + replacement : l));
    }

    private static NodeInfo Node(string unit, bool replica, double cpu = 0, long? offset = null, bool? linkUp = null, long evicted = 0, long used = 1024, long max = 0, string policy = "allkeys-lru") =>
        new(unit, replica, used, max, policy, evicted, cpu, offset, replica ? linkUp ?? true : null);

    // The names of the fields, less those that change with the traffic of the server and the format tag a verbatim reply carries before its first line.
    private static IServer RefusingNode()
    {
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisCommandException("This operation is not available unless admin mode is enabled: INFO")));
        server.ExecuteAsync("EVAL", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM User x has no permissions to run the 'eval' command")));
        return server;
    }

    private static IServer DenyingNode()
    {
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM User x has no permissions to run the 'info' command")));
        server.IsConnected.Returns(true);
        return server;
    }

    private static IServer FailingNode(string error)
    {
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, error)));
        server.IsConnected.Returns(true);
        return server;
    }

    private static IServer DisabledNode()
    {
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "ERR unknown command 'INFO', with args beginning with:")));
        server.IsConnected.Returns(true);
        return server;
    }

    private static IServer AnsweringNode(string text)
    {
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromResult(RedisResult.Create((RedisValue)text)));
        server.IsConnected.Returns(true);
        return server;
    }

    private static string[] Fields(string text) =>
        [.. text.Split('\n').Select(line => line.Trim()).Where(line => line.Length > 0 && line[0] != '#' && line.Contains(':', StringComparison.Ordinal))
            .Select(line => line[..line.IndexOf(':', StringComparison.Ordinal)])
            .Where(name => name != "txt" && !name.StartsWith("errorstat_", StringComparison.Ordinal) && !(name.Length > 2 && name.StartsWith("db", StringComparison.Ordinal) && char.IsDigit(name[2])))];

    private sealed class Listed(ScanUnit unit) : IScanUnits
    {
        public Task<IReadOnlyList<ScanUnit>> ListAsync(CancellationToken cancellationToken) => Task.FromResult<IReadOnlyList<ScanUnit>>([unit]);
    }

    private sealed class ListedUnits(IReadOnlyList<ScanUnit> units) : IScanUnits
    {
        public Task<IReadOnlyList<ScanUnit>> ListAsync(CancellationToken cancellationToken) => Task.FromResult(units);
    }

    private sealed class Rig
    {
        public Rig()
        {
            Time = new ManualTimeProvider(Start);
            Latency = new MoverLatency(Time);
            var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
            Watch = new RedisInfoWatch(
                _ =>
                {
                    Reads++;
                    return Task.FromResult<IReadOnlyList<NodeInfo>>(Read is { } read ? read() : Nodes);
                },
                options,
                Time);
            Health = new RedisInfoHealthSource(Watch, Latency, options);
        }

        public ManualTimeProvider Time { get; }

        public IReadOnlyList<NodeInfo> Nodes { get; set; } = [];

        public Func<IReadOnlyList<NodeInfo>>? Read { get; set; }

        public int Reads { get; private set; }

        public MoverLatency Latency { get; }

        public RedisInfoWatch Watch { get; }

        public RedisInfoHealthSource Health { get; }

        // Reads the nodes once, ten seconds pass, reads them again, and judges the second reading.
        public async Task<KeyMoveHealth> HealthAsync(IReadOnlyList<NodeInfo> before, IReadOnlyList<NodeInfo> after)
        {
            Nodes = before;
            await Watch.ReadAsync(TestContext.Current.CancellationToken);
            Time.Advance(TimeSpan.FromSeconds(10));
            Nodes = after;
            return await Health.GetHealthAsync(TestContext.Current.CancellationToken);
        }
    }
}
