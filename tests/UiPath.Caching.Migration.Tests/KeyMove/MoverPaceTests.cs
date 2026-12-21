using System.Diagnostics.Metrics;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverPaceTests(RedisFixture fixture)
{
    // The mover reads the state and pays once per scan batch, so a test that counts either seeds a database of its own, where a pass is one batch whatever other tests left.
    private const int OwnDatabase = 7;
    private const int ConcurrentWidth = 16;
    private const string MovedField = "moved";
    private const string OomSkipField = "skipped:oom";
    private const string HealthMetric = RouterTelemetry.KeyMoveMoverHealth;
    private const string PauseMetric = RouterTelemetry.KeyMoveMoverPaused;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_health_source_that_says_red_pauses_the_runner_and_green_resumes_it()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 20).Select(i => $"k{i}").ToArray();
        await kit.SeedAsync(keys);
        var health = new MoveRateTests.FakeHealth { State = KeyMoveHealthState.Red };
        var host = kit.Host(rate: Fast(kit.Kit.Time, health));
        host.Start();
        try
        {
            var pause = await kit.Kit.Time.NextTimerAsync(Ct);

            (await kit.Db.HashLengthAsync(kit.Kit.Names.Progress(kit.Kit.Group))).Should().Be(0, "nothing is published while the health is red");
            (await kit.Kit.ExistsAsync(kit.Kit.N("k0"))).Should().BeFalse();
            (await kit.Kit.ExistsAsync(kit.Kit.L("k0"))).Should().BeTrue();

            health.State = KeyMoveHealthState.Green;
            kit.Kit.Time.Advance(pause);
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(20);
    }

    [Fact]
    public async Task A_health_read_the_client_refuses_for_want_of_admin_mode_does_not_pause_the_runner_and_is_alerted_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 20).Select(i => $"k{i}").ToArray();
        await kit.SeedAsync(keys);
        var unit = (await kit.UnitIdsAsync()).Should().ContainSingle().Subject;
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = Fast(kit.Kit.Time, health, o => o.StartKeysPerSecond = 1e9);
        var host = kit.Host(rate: rate);
        host.Start();
        try
        {
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(20, "nothing paused the runner");
        rate.RateOf(unit).KeysPerSecond.Should().Be(1e9, "the unit stayed at its start rate");
        kit.Kit.Plane.Alerts.Where(a => a.Code == "health_admin_unavailable").Should().ContainSingle().Which.Detail.Should().Be(AimdMoveRate.AdminUnavailableDetail);
    }

    [Fact]
    public async Task A_connection_that_refuses_the_health_read_and_the_script_holds_the_start_rate_and_alerts_once()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 20).Select(i => $"k{i}")]);
        var unit = (await kit.UnitIdsAsync()).Should().ContainSingle().Subject;
        await using var denied = await NoScriptConnection.CreateAsync(fixture.ConnectionString);
        var options = Quiet(o => o.StartKeysPerSecond = 1e9);
        var watch = RedisInfoWatch.Over(new MultiplexerScanUnits(() => denied.Connection), options, kit.Kit.Time.Manual);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, new MoverLatency(kit.Kit.Time.Manual), options), options, kit.Kit.Time.Manual);
        var host = kit.Host(rate: rate);
        host.Start();
        try
        {
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(20, "nothing paused the runner");
        rate.RateOf(unit).KeysPerSecond.Should().Be(1e9, "the unit stayed at its start rate");
        kit.Kit.Plane.Alerts.Where(a => a.Code == "health_admin_unavailable").Should().ContainSingle();
    }
    [Fact]
    public async Task A_hold_alert_inside_the_throttle_of_an_equal_earlier_alert_is_still_delivered_because_its_episode_is_named_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(["k0", "k1"]);
        var unit = (await kit.Units.ListAsync(Ct)).Single();
        var sent = new List<KeyMoveAlert>();
        var alerts = new ThrottledAlerts(sent.Add, kit.Kit.Clock, TimeSpan.FromHours(1));
        alerts.Raise(new KeyMoveAlert(kit.Kit.Group, AimdMoveRate.AdminUnavailableAlert, AimdMoveRate.AdminUnavailableDetail));
        sent.Clear();
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = Fast(kit.Kit.Time, health, o => o.StartKeysPerSecond = 1e9);
        var runner = new MoverUnitRunner(kit.Kit.Group, unit, MoverKit.MoveId, kit.Kit.Id, _ => Task.FromResult(true), kit.Kit.Plane, kit.Space, new Dictionary<string, IMoveTarget> { [kit.Kit.Cid] = kit.Target }, string.Empty, MoverKit.Quick, rate, kit.Kit.Clock, alerts);

        await runner.RunOnceAsync(kit.Kit.Plane.Data!, Ct);

        sent.Should().ContainSingle(a => a.Code == AimdMoveRate.AdminUnavailableAlert);
    }

    [Fact]
    public async Task The_admin_alert_is_raised_while_the_move_is_paused_and_not_only_once_the_pause_ends()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(["k0", "k1"]);
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = new PausedMoveRate(Fast(kit.Kit.Time, health, o => o.StartKeysPerSecond = 1e9));
        var host = kit.Host(rate: rate);
        host.Start();
        try
        {
            for (var i = 0; i < 20 && !kit.Kit.Plane.Alerts.Any(a => a.Code == "health_admin_unavailable"); i++)
            {
                kit.Kit.Time.Advance(await kit.Kit.Time.NextTimerAsync(Ct));
            }

            kit.Kit.Plane.Alerts.Should().ContainSingle(a => a.Code == "health_admin_unavailable", "the unit is still paused, and the refusal is already reported");
            (await kit.PassedAsync()).Should().BeFalse();
            rate.Pause = null;
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        kit.Kit.Plane.Alerts.Where(a => a.Code == "health_admin_unavailable").Should().ContainSingle();
    }

    [Fact]
    public async Task The_admin_alert_is_raised_once_for_the_move_however_long_the_hold_lasts()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 5).Select(i => $"k{i}")]);
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = new MinutesPerKey(Fast(kit.Kit.Time, health, o => o.StartKeysPerSecond = 1e9), kit.Kit.Time);
        var host = kit.Host(options: MoverKit.Quick with { AlertEvery = TimeSpan.FromMinutes(1) }, rate: rate);
        host.Start();
        try
        {
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        // Every key took two minutes, so each wait for the pause was past the throttle of the alert: it still came once.
        (await kit.ProgressAsync())[MovedField].Should().Be(5);
        kit.Kit.Plane.Alerts.Where(a => a.Code == "health_admin_unavailable").Should().ContainSingle();
    }

    [Theory]
    [InlineData("memory_ceiling")]
    [InlineData("memory_growth")]
    [InlineData("evicted")]
    [InlineData("noeviction")]
    public async Task A_memory_rule_stops_every_publish_while_it_holds_and_the_runner_goes_on_when_it_lifts(string reason)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 20).Select(i => $"k{i}")]);
        var health = new MoveRateTests.FakeHealth { PauseReason = reason };
        var host = kit.Host(rate: Fast(kit.Kit.Time, health));
        host.Start();
        try
        {
            var pause = await kit.Kit.Time.NextTimerAsync(Ct);

            (await kit.Db.HashLengthAsync(kit.Kit.Names.Progress(kit.Kit.Group))).Should().Be(0);

            health.PauseReason = null;
            kit.Kit.Time.Advance(pause);
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(20);
    }

    [Fact]
    public async Task A_pause_in_the_middle_of_a_batch_holds_the_unit_lease_and_stops_before_the_next_key()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 30).Select(i => $"k{i}")]);
        var health = new MoveRateTests.FakeHealth();
        var fifth = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var counting = new CountingTarget(kit.Target)
        {
            Before = async (_, _) =>
            {
                if (Interlocked.Increment(ref calls) == 5)
                {
                    fifth.SetResult();
                    await release.Task.WaitAsync(Ct);
                }

                return null;
            },
        };
        var rate = Fast(kit.Kit.Time, health);
        var host = kit.Host(rate: rate, wrap: _ => counting);
        var unit = (await kit.UnitIdsAsync()).Single();
        host.Start();
        try
        {
            await fifth.Task.WaitAsync(Ct);
            health.State = KeyMoveHealthState.Red;
            kit.Kit.Time.Advance(TimeSpan.FromMilliseconds(20));
            (await rate.PauseReasonAsync(unit, Ct)).Should().Be("red");
            release.SetResult();
            await kit.Kit.Time.AdvanceNextTimerAsync(Ct);
            var frozen = counting.Total;
            var pause = await kit.Kit.Time.NextTimerAsync(Ct);

            counting.Total.Should().Be(frozen, "no key is moved while paused");
            frozen.Should().BeLessThan(30);
            (await kit.Db.KeyExistsAsync(kit.Kit.Names.UnitLease(kit.Kit.Group, unit))).Should().BeTrue("the pause renews the lease");

            health.State = KeyMoveHealthState.Green;
            kit.Kit.Time.Advance(pause);
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(30);
    }

    [Fact]
    public async Task An_OOM_reply_to_a_publish_backs_the_mover_off_and_the_key_is_tried_again_after_it()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync([.. Enumerable.Range(0, 10).Select(i => $"k{i}")]);
        fault!.Fail(Oom(), 1);
        var rate = Fast(kit.Kit.Time, new MoveRateTests.FakeHealth(), o => o.OomBackoff = TimeSpan.FromMilliseconds(300));
        var host = kit.Host(rate: rate);
        var started = kit.Kit.Clock.GetTimestamp();
        host.Start();
        try
        {
            var pause = await kit.Kit.Time.NextTimerAsync(Ct);
            (await rate.PauseReasonAsync("probe", Ct)).Should().Be("oom_backoff");
            kit.Kit.Time.Advance(pause);
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        kit.Kit.Clock.GetElapsedTime(started).Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(250), "the mover stopped for the backoff");
        fault.Faulted.Should().Be(1);
        var progress = await kit.ProgressAsync();
        progress[MovedField].Should().Be(10, "the refused key was published after the backoff");
        progress.Should().NotContainKey(OomSkipField);
    }

    [Fact]
    public async Task A_second_OOM_on_the_same_key_leaves_it_for_the_next_pass_and_is_counted()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync([.. Enumerable.Range(0, 10).Select(i => $"k{i}")]);
        fault!.Fail(Oom(), 2);
        var host = kit.Host(rate: Fast(kit.Kit.Time, new MoveRateTests.FakeHealth(), o => o.OomBackoff = TimeSpan.FromMilliseconds(100)));

        await RunBatchAsync(kit, host, OomSkipField);

        var progress = await kit.ProgressAsync();
        progress[MovedField].Should().Be(9);
        progress[OomSkipField].Should().Be(1);
    }

    [Fact]
    public async Task A_timeout_is_counted_as_one_for_the_health_source_and_the_key_waits_for_the_next_pass()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync([.. Enumerable.Range(0, 10).Select(i => $"k{i}")]);
        fault!.Fail(new TimeoutException("Timeout performing EVAL"), 1);
        var latency = new MoverLatency(kit.Kit.Clock);
        var rate = new AimdMoveRate(new MoveRateTests.FakeHealth(), Quiet(), kit.Kit.Time.Manual, latency);
        var host = kit.Host(rate: rate);

        await RunBatchAsync(kit, host, "skipped:timeout");

        var progress = await kit.ProgressAsync();
        progress[MovedField].Should().Be(9);
        progress["skipped:timeout"].Should().Be(1);
        latency.TakeTimeouts().Should().Be(1);
    }

    [Fact]
    public void The_router_keeps_no_latency_histogram_so_nothing_the_mover_does_can_reach_one()
    {
        RouterTelemetry.CountMoverHealth("green");
        var histograms = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, _) =>
        {
            if (instrument.Meter.Name == RouterTelemetry.MeterName && instrument.GetType().GetGenericTypeDefinition() == typeof(Histogram<>))
            {
                histograms.Add(instrument.Name);
            }
        };
        listener.Start();

        histograms.Should().BeEmpty("the health source leaves the application p99 out until the router has a histogram fed by non-mover calls; a histogram added later must never be fed by the mover");
    }

    [Fact]
    public async Task The_counters_name_the_pause_the_health_state_and_the_rate_changes_with_bounded_tags()
    {
        var seen = new System.Collections.Concurrent.ConcurrentBag<(string Name, string Tag)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == RouterTelemetry.MeterName)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                seen.Add((instrument.Name, $"{tag.Key}={tag.Value}"));
            }
        });
        listener.Start();
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 3, 4, 12, 0, 0, TimeSpan.Zero));
        var health = new MoveRateTests.FakeHealth { State = KeyMoveHealthState.Amber };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), time);
        await rate.PauseReasonAsync("u1", Ct);
        health.State = KeyMoveHealthState.Red;
        time.Advance(TimeSpan.FromSeconds(10));
        await rate.PauseReasonAsync("u1", Ct);

        seen.Should().Contain((HealthMetric, "state=amber"));
        seen.Should().Contain((HealthMetric, "state=red"));
        seen.Should().Contain((RouterTelemetry.KeyMoveRateChanges, "direction=down"));
        seen.Should().Contain((PauseMetric, "reason=red"));
        seen.Where(s => s.Name is PauseMetric or HealthMetric or RouterTelemetry.KeyMoveRateChanges).Select(s => s.Tag).Should().OnlyContain(t => t.StartsWith("reason=", StringComparison.Ordinal) || t.StartsWith("state=", StringComparison.Ordinal) || t.StartsWith("direction=", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Every_key_is_reserved_before_it_is_captured_and_the_bytes_of_each_value_are_paid_before_the_next_key()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(Enumerable.Range(0, 12).ToDictionary(i => $"k{i}", i => (new string('x', 1000), (TimeSpan?)null)));
        var rate = new RecordingRate();
        var checking = new ChargedFirst(kit.Target, rate);
        var host = kit.Host(rate: rate, wrap: _ => checking);

        await kit.RunOnePassAsync(host);

        checking.Uncharged.Should().Be(0, "no key was captured before its reservation, and the bytes of the values before it were paid");
        rate.Keys.Should().Be(12, "a pass of one batch, which is also the final one, is charged in full");
        rate.Bytes.Should().BeGreaterThanOrEqualTo(12_000);
        rate.Bytes.Should().Be(checking.Bytes, "every byte published is charged once, the last value's before the cursor moves on");
        (await kit.ProgressAsync())[MovedField].Should().Be(12);
    }

    [Fact]
    public async Task Keys_that_run_together_are_each_reserved_before_they_start_and_every_byte_and_key_is_charged_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(Enumerable.Range(0, 12).ToDictionary(i => $"k{i}", i => (new string('x', 1000), (TimeSpan?)null)));
        var rate = new RecordingRate();
        var reserved = new ReservedFirst(kit.Target, rate);
        var host = kit.Host(options: MoverKit.Quick with { KeyConcurrency = ConcurrentWidth }, rate: rate, wrap: _ => reserved);

        await kit.RunOnePassAsync(host);

        // The bytes of a value are known only after its read, and the keys beside it have reserved by then: they are charged to a later reservation, or to the last one of the batch.
        reserved.Unreserved.Should().Be(0, "no key started before its reservation");
        rate.Keys.Should().Be(12);
        rate.Bytes.Should().Be(reserved.Bytes, "every byte published is charged once, the last values' before the cursor moves on");
        rate.Owed.Should().Be(0, "no debt is left when the batch ends");
        rate.ObservedMoved.Should().Be(12, "the rate hears of each key, which it needs to rise while the unit moves keys");
        (await kit.ProgressAsync())[MovedField].Should().Be(12);
    }

    [Fact]
    public async Task A_value_whose_debt_outlasts_the_fence_is_published_and_the_debt_is_paid_before_the_next_key_is_captured()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync(Enumerable.Range(0, 4).ToDictionary(i => $"k{i}", i => (new string('x', 4000), (TimeSpan?)null)));

        // A byte costs a tenth of a millisecond: a value of 4000 bytes asks for some 400 ms, longer than a fence life of 300 ms.
        // The wait runs on the fake clock and a fence's TTL on the server's, so the life is checked on the fake clock; the real fence keeps its default life, which a slow host cannot outlast.
        var fenceLife = TimeSpan.FromMilliseconds(300);
        var rate = new RecordingRate { MillisecondsPer10Bytes = 1 };
        var started = kit.Kit.Clock.GetTimestamp();
        var published = new System.Collections.Concurrent.ConcurrentQueue<TimeSpan>();
        fault!.AfterPublish = reply =>
        {
            if ((long)reply == MoveScripts.Published)
            {
                published.Enqueue(kit.Kit.Clock.GetElapsedTime(started));
            }
        };
        var starts = new StartTimes(kit.Target, kit.Kit.Clock, started);
        var host = kit.Host(rate: rate, wrap: _ => starts);

        await kit.RunOnePassAsync(host);

        var progress = await kit.ProgressAsync();
        progress[MovedField].Should().Be(4);
        progress.Keys.Should().NotContain(k => k.StartsWith("skipped:", StringComparison.Ordinal));
        var order = starts.Times.OrderBy(t => t).ToArray();
        var done = published.OrderBy(t => t).ToArray();
        done.Should().HaveCount(4, "each key is published once");
        for (var i = 0; i < 4; i++)
        {
            (done[i] - order[i]).Should().BeLessThan(fenceLife, "the wait never sits between the capture and the publish, so the fence is alive at every publish");
            if (i > 0)
            {
                (order[i] - done[i - 1]).Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(350), "the debt of the value before is paid before the next key is captured");
            }
        }
    }

    [Fact]
    public async Task A_restart_after_a_refused_publish_and_an_OOM_retry_charge_each_key_once()
    {
        MoverKit? made = null;
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(
            fixture,
            interceptDb: db => PublishFaultingDatabase.Over(db, out fault),
            schedule: new WriterAtPublish(async () => await made!.Db.StringSetAsync(made.Kit.Names.ForwardFence(made.Kit.N("k0")), "moved-by-a-writer")));
        made = kit;
        await kit.SeedAsync("k0");

        // The first publish finds the fence moved; the second is refused by the server for memory; the third goes through.
        var armed = 0;
        fault!.BeforePublish = () =>
        {
            if (Interlocked.Exchange(ref armed, 1) == 0)
            {
                fault.Fail(Oom(), 1);
            }
        };
        var rate = new RecordingRate();
        var checking = new ChargedFirst(kit.Target, rate);
        var host = kit.Host(rate: rate, wrap: _ => checking, options: MoverKit.Quick);

        await kit.RunOnePassAsync(host);

        (await kit.ProgressAsync())[MovedField].Should().Be(1);
        fault.Faulted.Should().Be(1);
        rate.Bytes.Should().Be(checking.Bytes, "a key whose publish was refused, or refused by the server for memory, is charged for the one value that was moved");
    }

    [Fact]
    public async Task A_stop_right_after_a_publish_leaves_every_value_but_the_last_charged()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync(Enumerable.Range(0, 8).ToDictionary(i => $"k{i}", i => (new string('x', 4000), (TimeSpan?)null)));
        var rate = new RecordingRate();
        var host = kit.Host(rate: rate);
        var stopping = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        fault!.AfterPublish = _ => stopping.TrySetResult(host.StopAsync());
        host.Start();
        await (await stopping.Task.WaitAsync(Ct));

        var published = 0;
        long size = 0;
        for (var i = 0; i < 8; i++)
        {
            if (await kit.Kit.ExistsAsync(kit.Kit.N($"k{i}")))
            {
                published++;
                size = await kit.Db.StringLengthAsync(kit.Kit.N($"k{i}"));
            }
        }

        published.Should().BeGreaterThan(0);
        size.Should().BeGreaterThanOrEqualTo(4000);
        rate.Bytes.Should().BeGreaterThanOrEqualTo((published - 1) * size, "the burst a stop can leave unpaid is one value");
    }

    [Fact]
    public async Task Repeated_interruptions_and_a_handover_to_a_new_runner_on_the_node_still_pay_every_published_value()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault));
        await kit.SeedAsync(Enumerable.Range(0, 8).ToDictionary(i => $"k{i}", i => (new string('x', 4000), (TimeSpan?)null)));

        // One rate for the node, as in the process; each round is a new host with new runners, stopped right after a publish.
        var rate = new RecordingRate();
        var published = 0;
        for (var round = 0; round < 3; round++)
        {
            var host = kit.Host(rate: rate);
            var stopping = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
            fault!.AfterPublish = _ =>
            {
                Interlocked.Increment(ref published);
                stopping.TrySetResult(host.StopAsync());
            };
            host.Start();
            await (await stopping.Task.WaitAsync(Ct));
        }

        published.Should().BeGreaterThanOrEqualTo(3);
        (rate.Bytes + rate.Owed).Should().BeGreaterThanOrEqualTo(published * 4000L, "a value published by a runner that was stopped is still owed by the node, and paid by whoever takes the unit");

        fault!.AfterPublish = null;
        await kit.RunOnePassAsync(kit.Host(rate: rate));

        rate.Owed.Should().Be(0, "the runner that took the unit paid the debt before its next capture");
        rate.Bytes.Should().BeGreaterThanOrEqualTo(8 * 4000L);
    }

    [Fact]
    public async Task The_default_health_stack_stays_green_while_the_mover_is_paced_hard_because_the_waits_are_not_in_its_p99()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(Enumerable.Range(0, 24).ToDictionary(i => $"k{i:D2}", i => (new string('x', 4000), (TimeSpan?)null)));
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions
        {
            StartKeysPerSecond = 1e12,
            MaxKeysPerSecond = 1e12,
            StartBytesPerSecond = 20_000,
            MinBytesPerSecond = 20_000,
            MaxBytesPerSecond = 20_000,
            EvaluationInterval = TimeSpan.FromMilliseconds(20),
            MoverP99Amber = TimeSpan.FromMilliseconds(100),
            MoverP99Red = TimeSpan.FromMilliseconds(150),
        });
        var latency = new MoverLatency(kit.Kit.Clock);
        var watch = new RedisInfoWatch(_ => Task.FromResult<IReadOnlyList<NodeInfo>>([new NodeInfo("u1", false, 1024, 0, "allkeys-lru", 0, 1, 100, null)]), options, kit.Kit.Time.Manual);
        var rate = new AimdMoveRate(new RedisInfoHealthSource(watch, latency, options), options, kit.Kit.Time.Manual, latency);
        var unit = (await kit.UnitIdsAsync()).Single();
        var host = kit.Host(rate: rate);
        var started = kit.Kit.Clock.GetTimestamp();

        await kit.RunOnePassAsync(host);

        kit.Kit.Clock.GetElapsedTime(started).Should().BeGreaterThan(TimeSpan.FromSeconds(3), "each value waits some 200 ms at 20 KB a second, longer than the red limit of the p99");
        latency.P99(TimeSpan.FromMinutes(1)).Should().NotBeNull().And.BeLessThan(TimeSpan.FromMilliseconds(100), "the samples are the time Redis took, not the waits");
        rate.RateOf(unit).BytesPerSecond.Should().Be(20_000);
        (await rate.PauseReasonAsync(unit, Ct)).Should().BeNull("the health stayed green: the pace did not halve the rate or pause the unit");
        (await kit.ProgressAsync())[MovedField].Should().Be(24);
    }

    [Fact]
    public async Task A_unit_paced_for_more_than_a_few_polls_shows_the_pacing_pause_and_a_short_pace_does_not()
    {
        var pacing = new System.Collections.Concurrent.ConcurrentBag<long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == RouterTelemetry.MeterName && instrument.Name == PauseMetric)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag is { Key: "reason", Value: "pacing" })
                {
                    pacing.Add(value);
                }
            }
        });
        listener.Start();

        // Under four polls of 40 ms.
        await using (var shortKit = await MoverKit.CreateAsync(fixture))
        {
            await shortKit.SeedAsync([.. Enumerable.Range(0, 3).Select(i => $"k{i}")]);
            await shortKit.RunOnePassAsync(shortKit.Host(rate: new RecordingRate { FirstDelay = TimeSpan.FromMilliseconds(100) }));
        }

        pacing.Should().BeEmpty("a wait of a few polls is not a pause");

        await using var longKit = await MoverKit.CreateAsync(fixture);
        await longKit.SeedAsync([.. Enumerable.Range(0, 3).Select(i => $"k{i}")]);
        var rate = new RecordingRate { FirstDelay = TimeSpan.FromMilliseconds(600) };
        await longKit.RunOnePassAsync(longKit.Host(rate: rate));

        pacing.Should().ContainSingle("one wait is reported once, not on every slice");
        rate.PauseChecks.Should().BeGreaterThan(8, "the pause is looked at on every slice of a wait, so one that begins during it is seen at once");
    }

    [Fact]
    public async Task A_wait_in_progress_follows_what_the_rate_says_is_left()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 3).Select(i => $"k{i}")]);
        var rate = new RecordingRate { FirstDelay = TimeSpan.FromSeconds(30), Left = TimeSpan.Zero };
        var started = kit.Kit.Clock.GetTimestamp();

        await kit.RunOnePassAsync(kit.Host(rate: rate));

        kit.Kit.Clock.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(15), "a reload that raised the rate ended the wait of 30 s at the next slice");
        (await kit.ProgressAsync())[MovedField].Should().Be(3);
    }

    [Fact]
    public async Task A_pace_of_one_slice_still_asks_whether_the_state_allows_the_unit_to_go_on()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 5).Select(i => $"k{i}")]);

        // A poll of 5 s keeps the host's own look at the state out of the 20 ms of the pace: the only look in it is the runner's.
        var reads = 0;
        var atReserve = -1;
        var atCapture = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var rate = new RecordingRate { FirstDelay = TimeSpan.FromMilliseconds(20), OnFirst = () => atReserve = Volatile.Read(ref reads) };
        var host = kit.Host(
            rate: rate,
            options: MoverKit.Quick with { MoverPollInterval = TimeSpan.FromSeconds(5) },
            readState: _ =>
            {
                Interlocked.Increment(ref reads);
                return Task.FromResult<StateRecord?>(kit.State());
            },
            wrap: inner => new FirstMove(inner, () => atCapture.TrySetResult(Volatile.Read(ref reads))));
        host.Start();
        try
        {
            await kit.Kit.Time.AdvanceNextTimerAsync(Ct);
            var seen = await atCapture.Task.WaitAsync(Ct);

            atReserve.Should().BeGreaterThanOrEqualTo(0);
            seen.Should().BeGreaterThan(atReserve, "a pace shorter than one poll is followed by a look at the state before the key is captured");
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task A_pace_shorter_than_a_timer_is_carried_into_the_next_key_so_the_rate_holds_without_a_state_read_per_key()
    {
        const int Keys = 40;
        const double KeysPerSecond = 4000;
        await using var kit = await MoverKit.CreateAsync(fixture, database: OwnDatabase);
        string[] keys = [.. Enumerable.Range(0, Keys).Select(i => $"k{i:D2}")];
        await kit.SeedAsync(keys);
        var reads = 0;
        var spinning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rate = Fast(kit.Kit.Time, new MoveRateTests.FakeHealth(), o => (o.StartKeysPerSecond, o.MaxKeysPerSecond) = (KeysPerSecond, KeysPerSecond));
        var host = kit.Host(
            rate: rate,
            readState: _ =>
            {
                if (Interlocked.Increment(ref reads) > Keys)
                {
                    spinning.TrySetResult();
                }

                return Task.FromResult<StateRecord?>(kit.State());
            });
        var paces = new List<TimeSpan>();
        host.Start();
        try
        {
            while (true)
            {
                var next = kit.Kit.Time.NextTimerAsync(Ct).AsTask();
                if (await Task.WhenAny(next, spinning.Task) == spinning.Task)
                {
                    break;
                }

                var wait = await next;
                if (wait == MoverKit.Quick.MoverPassInterval)
                {
                    break;
                }

                if (wait < MoverKit.Quick.MoverPollInterval)
                {
                    paces.Add(wait);
                }

                kit.Kit.Time.Advance(wait);
            }
        }
        finally
        {
            await host.StopAsync();
        }

        reads.Should().BeLessThan(Keys / 2, "the state is read once per wait, not once per key");
        (await kit.ProgressAsync())[MovedField].Should().Be(Keys);
        paces.Should().OnlyContain(p => p >= TimeSpan.FromMilliseconds(1), "a wait shorter than a timer can keep ends at once and only repeats the checks");
        paces.Should().OnlyContain(p => p < TimeSpan.FromMilliseconds(1) + TimeSpan.FromSeconds(1 / KeysPerSecond), "a unit runs at most 1 ms ahead of its rate");
        paces.Aggregate(TimeSpan.Zero, (sum, p) => sum + p).Should().BeGreaterThanOrEqualTo(TimeSpan.FromSeconds((Keys - 4) / KeysPerSecond), "the keys not waited for are waited out by a later key");
    }

    [Fact]
    public async Task A_key_held_after_its_payment_gives_the_next_key_no_earlier_slot()
    {
        await using var kit = await MoverKit.CreateAsync(fixture, database: OwnDatabase);
        string[] keys = ["k0", "k1", "k2", "k3"];
        await kit.SeedAsync(keys);
        var rate = new HeldAfterPayment(Fast(kit.Kit.Time, new MoveRateTests.FakeHealth(), o => (o.StartKeysPerSecond, o.MaxKeysPerSecond) = (100, 100)), kit.Kit.Time.Manual, heldReservation: 1);
        var host = kit.Host(rate: rate);
        host.Start();
        try
        {
            for (var i = 0; i < 1_000; i++)
            {
                var wait = await kit.Kit.Time.NextTimerAsync(Ct);
                if (wait == MoverKit.Quick.MoverPassInterval)
                {
                    break;
                }

                kit.Kit.Time.Advance(wait);
            }
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.ProgressAsync())[MovedField].Should().Be(keys.Length);
        rate.Reserved[2].Should().Be(TimeSpan.FromMilliseconds(10), "the held key's slot began when its work did, so the next key waits its own slot");
    }

    [Fact]
    public async Task A_key_tried_again_after_an_out_of_memory_backoff_gives_the_next_key_no_earlier_slot()
    {
        PublishFaultingDatabase? fault = null;
        await using var kit = await MoverKit.CreateAsync(fixture, interceptDb: db => PublishFaultingDatabase.Over(db, out fault), database: OwnDatabase);
        string[] keys = ["k0", "k1", "k2"];
        await kit.SeedAsync(keys);
        fault!.Fail(Oom(), 1);
        var inner = Fast(kit.Kit.Time, new MoveRateTests.FakeHealth(), o => (o.StartKeysPerSecond, o.MaxKeysPerSecond, o.OomBackoff) = (100, 100, TimeSpan.FromMilliseconds(300)));
        var rate = new HeldAfterPayment(inner, kit.Kit.Time.Manual, heldReservation: -1);
        var host = kit.Host(rate: rate);
        host.Start();
        try
        {
            for (var i = 0; i < 1_000; i++)
            {
                var wait = await kit.Kit.Time.NextTimerAsync(Ct);
                if (wait == MoverKit.Quick.MoverPassInterval)
                {
                    break;
                }

                kit.Kit.Time.Advance(wait);
            }
        }
        finally
        {
            await host.StopAsync();
        }

        fault.Faulted.Should().Be(1);
        (await kit.ProgressAsync())[MovedField].Should().Be(keys.Length);
        rate.Reserved[1].Should().Be(TimeSpan.FromMilliseconds(10), "the retry began after the backoff, so the next key waits its own slot");
    }

    [Fact]
    public async Task Two_runners_with_large_values_keep_to_one_byte_cap()
    {
        await using var first = await MoverKit.CreateAsync(fixture);
        await using var second = await MoverKit.CreateAsync(fixture, clock: new ObservedClock(first.Kit.Time.Manual));
        var big = Enumerable.Range(0, 5).ToDictionary(i => $"k{i}", i => (new string('x', 40_000), (TimeSpan?)null));
        await first.SeedAsync(big);
        await second.SeedAsync(big);

        // 400 KB in all at 200 KB a second under one cap take 2 s; two caps, one for each runner, would take 1 s.
        var shared = Fast(first.Kit.Time, new MoveRateTests.FakeHealth(), o => o.GlobalBytesPerSecond = 200_000);
        var hostA = first.Host(rate: new NamedRate(shared, "first"));
        var hostB = second.Host(rate: new NamedRate(shared, "second"));
        var started = first.Kit.Clock.GetTimestamp();
        hostA.Start();
        hostB.Start();
        try
        {
            await WaitForSharedPassesAsync(first, second);
        }
        finally
        {
            await hostA.StopAsync();
            await hostB.StopAsync();
        }

        first.Kit.Clock.GetElapsedTime(started).Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(1700));
    }

    [Fact]
    public async Task A_pace_longer_than_the_lease_renews_the_lease_so_no_takeover_happens()
    {
        var capture = new PausingSchedule(SchedulePointStep.Capture);
        KeyRecordingDatabase? recorder = null;
        await using var kit = await MoverKit.CreateAsync(fixture, schedule: capture, interceptDb: db => KeyRecordingDatabase.Over(db, out recorder));
        await kit.SeedAsync([.. Enumerable.Range(0, 5).Select(i => $"k{i}")]);
        var unit = (await kit.UnitIdsAsync()).Single();
        var lease = kit.Kit.Names.UnitLease(kit.Kit.Group, unit).ToString();
        var options = MoverKit.Quick with { MoverPollInterval = TimeSpan.FromMilliseconds(200), LeaseTtl = TimeSpan.FromMilliseconds(600) };
        var rate = new RecordingRate { FirstDelay = TimeSpan.FromMilliseconds(1800) };
        var host = kit.Host(rate: rate, options: options);
        host.Start();
        try
        {
            var clock = kit.Kit.Time;
            var slices = new List<TimeSpan>();
            var slice = await clock.NextTimerAsync(Ct);
            var before = LeaseWrites();
            var remaining = rate.FirstDelay;
            while (remaining > slice)
            {
                slice.Should().BePositive();
                slices.Add(slice);
                clock.Advance(slice);
                remaining -= slice;
                slice = await clock.NextTimerAsync(Ct);
                LeaseWrites().Should().Be(before + slices.Count, "each completed pace slice renews the lease");
            }

            slice.Should().Be(remaining);
            slices.Add(slice);
            slices.Count.Should().BeGreaterThanOrEqualTo(3);
            slices.Should().OnlyContain(delay => delay < options.LeaseTtl);
            (await kit.Kit.ExistsAsync(kit.Kit.N("k0"))).Should().BeFalse("nothing is published before the reservation has been waited out");

            clock.Advance(slice);
            await capture.ReachedAsync.WaitAsync(Ct);
            LeaseWrites().Should().Be(before + slices.Count, "the final slice renews the lease before the key is captured");
            capture.Release();
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            capture.Release();
            await host.StopAsync();
        }

        var progress = await kit.ProgressAsync();
        progress[MovedField].Should().Be(5);
        progress.Should().NotContainKey("lease_takeovers", "the lease never lapsed");

        int LeaseWrites() => recorder!.Touched.Count(key => key == lease);
    }

    [Fact]
    public async Task A_pace_in_which_ownership_is_lost_ends_the_pass_with_no_write()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 5).Select(i => $"k{i}")]);
        var acked = true;
        var rate = new RecordingRate { FirstDelay = TimeSpan.FromMilliseconds(1500) };
        var host = kit.Host(rate: rate, state: () => kit.State("S3", acked));
        host.Start();
        try
        {
            var waiting = await kit.Kit.Time.NextTimerAsync(Ct);
            acked = false;
            kit.Kit.Time.Advance(waiting);
            await kit.Kit.Time.NextTimerAsync(Ct);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.Kit.ExistsAsync(kit.Kit.N("k0"))).Should().BeFalse("the acknowledgement was withdrawn while the unit waited, so nothing is published after");
        (await kit.Kit.ExistsAsync(kit.Kit.L("k0"))).Should().BeTrue();
        (await kit.ProgressAsync()).GetValueOrDefault(MovedField).Should().Be(0);
    }

    [Fact]
    public async Task Two_hosts_that_share_one_rate_keep_to_one_cap_of_the_node()
    {
        await using var first = await MoverKit.CreateAsync(fixture);
        await using var second = await MoverKit.CreateAsync(fixture, clock: new ObservedClock(first.Kit.Time.Manual));
        await first.SeedAsync([.. Enumerable.Range(0, 15).Select(i => $"k{i}")]);
        await second.SeedAsync([.. Enumerable.Range(0, 15).Select(i => $"k{i}")]);

        // 30 keys at 50 a second under one cap take 0.6 s; two caps of 50, one for each host, would take 0.3 s.
        var shared = Fast(first.Kit.Time, new MoveRateTests.FakeHealth(), o => o.GlobalKeysPerSecond = 50);
        var hostA = first.Host(rate: new NamedRate(shared, "first"));
        var hostB = second.Host(rate: new NamedRate(shared, "second"));
        var started = first.Kit.Clock.GetTimestamp();
        hostA.Start();
        hostB.Start();
        try
        {
            await WaitForSharedPassesAsync(first, second);
        }
        finally
        {
            await hostA.StopAsync();
            await hostB.StopAsync();
        }

        first.Kit.Clock.GetElapsedTime(started).Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(550));
        (await first.ProgressAsync())[MovedField].Should().Be(15);
        (await second.ProgressAsync())[MovedField].Should().Be(15);
    }

    private static async Task WaitForSharedPassesAsync(MoverKit first, MoverKit second)
    {
        var completed = MoverKit.Quick.MoverPassInterval;
        var clock = first.Kit.Time;
        var firstAlarm = await clock.NextAlarmAsync(Ct);
        var secondAlarm = await second.Kit.Time.NextAlarmAsync(Ct);
        while (firstAlarm.Delay != completed || secondAlarm.Delay != completed)
        {
            if (secondAlarm.Delay == completed || (firstAlarm.Delay != completed && firstAlarm.Due <= secondAlarm.Due))
            {
                AdvancePace(clock, firstAlarm.Due);
                firstAlarm = await clock.NextAlarmAsync(Ct);
            }
            else
            {
                AdvancePace(clock, secondAlarm.Due);
                secondAlarm = await second.Kit.Time.NextAlarmAsync(Ct);
            }
        }

        (await first.PassedAsync()).Should().BeTrue();
        (await second.PassedAsync()).Should().BeTrue();
    }

    private static void AdvancePace(ObservedClock clock, long due)
    {
        var remaining = clock.GetElapsedTime(clock.GetTimestamp(), due);
        if (remaining >= TimeSpan.Zero)
        {
            clock.Advance(remaining + TimeSpan.FromMilliseconds(1));
        }
    }

    // A key the server refused is not an accepted class, so the pass leaves no finished record: the batch is done when its counters are in.
    private static async Task RunBatchAsync(MoverKit kit, MoverHost host, string field)
    {
        host.Start();
        try
        {
            await kit.WaitPassAttemptAsync(host);
            var counters = await kit.ProgressAsync();
            counters.Should().ContainKey(field);
            counters.GetValueOrDefault(MovedField).Should().Be(9);
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.PassedAsync()).Should().BeFalse("a pass with a failed key is not a finished pass");
    }

    private static RedisServerException Oom() => new(RedisErrorKind.None, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.");

    private static StaticOptionsMonitor<KeyMoveMoverOptions> Quiet(Action<KeyMoveMoverOptions>? configure = null)
    {
        // Fast enough that a test is never waiting on the pace, and a reading every 20 ms so a change of the fakes shows at once.
        var options = new KeyMoveMoverOptions
        {
            StartKeysPerSecond = 1e12,
            MaxKeysPerSecond = 1e12,
            StartBytesPerSecond = 1e15,
            MaxBytesPerSecond = 1e15,
            EvaluationInterval = TimeSpan.FromMilliseconds(20),
        };
        configure?.Invoke(options);
        return new StaticOptionsMonitor<KeyMoveMoverOptions>(options);
    }

    private static AimdMoveRate Fast(ObservedClock clock, IKeyMoveHealthSource health, Action<KeyMoveMoverOptions>? configure = null) =>
        new(health, Quiet(configure), clock.Manual);

    // Holds the unit after one reservation's wait, as a pause that begins after a payment does, and records each reservation's wait; -1 holds none.
    internal sealed class HeldAfterPayment(IMoveRate inner, TimeProvider time, int heldReservation) : IMoveRate
    {
        private const string Held = "red";
        private static readonly TimeSpan Hold = TimeSpan.FromMilliseconds(400);

        private long _heldUntil;

        public List<TimeSpan> Reserved { get; } = [];

        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) =>
            time.GetUtcNow().UtcTicks < Interlocked.Read(ref _heldUntil) ? ValueTask.FromResult<string?>(Held) : inner.PauseReasonAsync(unit, cancellationToken);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => inner.EvaluateAsync(unit, cancellationToken);

        public string? PauseDetail(string unit) => inner.PauseDetail(unit);

        public TimeSpan Reserve(string unit, int keys, long bytes)
        {
            var wait = inner.Reserve(unit, keys, bytes);
            if (Reserved.Count == heldReservation)
            {
                Interlocked.Exchange(ref _heldUntil, (time.GetUtcNow() + wait + Hold).UtcTicks);
            }

            Reserved.Add(wait);
            return wait;
        }

        public void Begin(string unit) => inner.Begin(unit);

        public void Owe(string unit, long bytes) => inner.Owe(unit, bytes);

        public long TakeDebt(string unit) => inner.TakeDebt(unit);

        public TimeSpan? Remaining(string unit) => inner.Remaining(unit);

        public void Restart(string unit) => inner.Restart(unit);

        public void Observed(string unit, MoveResult result, TimeSpan elapsed) => inner.Observed(unit, result, elapsed);
    }

    // Each key moved costs two minutes of the clock the throttled alerts read.
    private sealed class MinutesPerKey(IMoveRate inner, ObservedClock clock) : IMoveRate
    {
        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) => inner.PauseReasonAsync(unit, cancellationToken);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => inner.EvaluateAsync(unit, cancellationToken);

        public string? PauseDetail(string unit) => inner.PauseDetail(unit);

        public string? HoldDetail(string unit) => inner.HoldDetail(unit);

        public bool FirstHold(string group) => inner.FirstHold(group);

        public TimeSpan Reserve(string unit, int keys, long bytes) => inner.Reserve(unit, keys, bytes);

        public void Owe(string unit, long bytes) => inner.Owe(unit, bytes);

        public long TakeDebt(string unit) => inner.TakeDebt(unit);

        public TimeSpan? Remaining(string unit) => inner.Remaining(unit);

        public void Begin(string unit) => inner.Begin(unit);

        public void Restart(string unit) => inner.Restart(unit);

        public void Observed(string unit, MoveResult result, TimeSpan elapsed)
        {
            inner.Observed(unit, result, elapsed);
            clock.Advance(TimeSpan.FromMinutes(2));
        }
    }
    private sealed class NamedRate(IMoveRate inner, string name) : IMoveRate
    {
        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) => inner.PauseReasonAsync(name, cancellationToken);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => inner.EvaluateAsync(name, cancellationToken);

        public string? PauseDetail(string unit) => inner.PauseDetail(name);

        public TimeSpan Reserve(string unit, int keys, long bytes) => inner.Reserve(name, keys, bytes);

        public void Owe(string unit, long bytes) => inner.Owe(name, bytes);

        public long TakeDebt(string unit) => inner.TakeDebt(name);

        public TimeSpan? Remaining(string unit) => inner.Remaining(name);

        public void Begin(string unit) => inner.Begin(name);

        public void Observed(string unit, MoveResult result, TimeSpan elapsed) => inner.Observed(name, result, elapsed);
    }

    // Charges are recorded, and the first reservation can ask for a long wait.
    private sealed class RecordingRate : IMoveRate
    {
        private int _keys;
        private long _bytes;
        private int _first;
        private int _pauseChecks;
        private long _owed;
        private int _observedMoved;

        public TimeSpan FirstDelay { get; init; }

        // What the rate says is left of a wait in progress; null leaves the count to the runner.
        public TimeSpan? Left { get; init; }

        // The wait of each reservation, in milliseconds for each 10 bytes.
        public int MillisecondsPer10Bytes { get; init; }

        public Action? OnFirst { get; init; }

        public int Keys => Volatile.Read(ref _keys);

        public long Bytes => Interlocked.Read(ref _bytes);

        public int ObservedMoved => Volatile.Read(ref _observedMoved);

        public int PauseChecks => Volatile.Read(ref _pauseChecks);

        // Bytes published and not yet reserved.
        public long Owed => Interlocked.Read(ref _owed);

        public void Owe(string unit, long bytes) => Interlocked.Add(ref _owed, bytes);

        public long TakeDebt(string unit) => Interlocked.Exchange(ref _owed, 0);

        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _pauseChecks);
            return ValueTask.FromResult<string?>(null);
        }

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public string? PauseDetail(string unit) => null;

        public TimeSpan Reserve(string unit, int keys, long bytes)
        {
            Interlocked.Add(ref _keys, keys);
            Interlocked.Add(ref _bytes, bytes);
            if (Interlocked.Exchange(ref _first, 1) == 0)
            {
                OnFirst?.Invoke();
                return FirstDelay + TimeSpan.FromMilliseconds(bytes / 10.0 * MillisecondsPer10Bytes);
            }

            return TimeSpan.FromMilliseconds(bytes / 10.0 * MillisecondsPer10Bytes);
        }

        public TimeSpan? Remaining(string unit) => Left;

        public void Observed(string unit, MoveResult result, TimeSpan elapsed)
        {
            if (result.Moved)
            {
                Interlocked.Increment(ref _observedMoved);
            }
        }
    }

    // Counts the keys that start before their reservation, and the bytes published.
    private sealed class ReservedFirst(IMoveTarget inner, RecordingRate rate) : IMoveTarget
    {
        private int _started;
        private int _unreserved;
        private long _bytes;

        public int Unreserved => Volatile.Read(ref _unreserved);

        public long Bytes => Interlocked.Read(ref _bytes);

        public string CacheId => inner.CacheId;

        public bool NoOrigin => inner.NoOrigin;

        public ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken) => inner.ProbeAsync(key, minTtl, decode, cancellationToken);

        public async ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken)
        {
            if (rate.Keys < Interlocked.Increment(ref _started))
            {
                Interlocked.Increment(ref _unreserved);
            }

            var result = await inner.MoveAsync(key, minTtl, identity, ownership, observeSourceTtl, cancellationToken);
            Interlocked.Add(ref _bytes, result.Bytes);
            return result;
        }
    }

    // Counts the keys that are captured before a reservation has been made for them, or before the bytes published ahead of them were paid, and the bytes published.
    private sealed class ChargedFirst(IMoveTarget inner, RecordingRate rate) : IMoveTarget
    {
        private int _handled;
        private int _uncharged;
        private long _bytes;

        public int Uncharged => Volatile.Read(ref _uncharged);

        public long Bytes => Interlocked.Read(ref _bytes);

        public string CacheId => inner.CacheId;

        public bool NoOrigin => inner.NoOrigin;

        public ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken) => inner.ProbeAsync(key, minTtl, decode, cancellationToken);

        public async ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken)
        {
            if (rate.Keys < Interlocked.Increment(ref _handled) || rate.Bytes < Interlocked.Read(ref _bytes))
            {
                Interlocked.Increment(ref _uncharged);
            }

            var result = await inner.MoveAsync(key, minTtl, identity, ownership, observeSourceTtl, cancellationToken);
            Interlocked.Add(ref _bytes, result.Bytes);
            return result;
        }
    }

    // Tells when the first key's promotion begins.
    private sealed class FirstMove(IMoveTarget inner, Action first) : IMoveTarget
    {
        public string CacheId => inner.CacheId;

        public bool NoOrigin => inner.NoOrigin;

        public ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken) => inner.ProbeAsync(key, minTtl, decode, cancellationToken);

        public ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken)
        {
            first();
            return inner.MoveAsync(key, minTtl, identity, ownership, observeSourceTtl, cancellationToken);
        }
    }

    // When each key's promotion began.
    private sealed class StartTimes(IMoveTarget inner, TimeProvider clock, long started) : IMoveTarget
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<TimeSpan> _times = new();

        public IReadOnlyCollection<TimeSpan> Times => _times;

        public string CacheId => inner.CacheId;

        public bool NoOrigin => inner.NoOrigin;

        public ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken) => inner.ProbeAsync(key, minTtl, decode, cancellationToken);

        public ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken)
        {
            _times.Enqueue(clock.GetElapsedTime(started));
            return inner.MoveAsync(key, minTtl, identity, ownership, observeSourceTtl, cancellationToken);
        }
    }
}
