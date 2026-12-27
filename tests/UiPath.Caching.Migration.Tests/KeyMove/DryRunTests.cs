using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The dry run on the real scripts: what it reports for each class, and that it writes nothing.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class DryRunTests(RedisFixture fixture)
{
    private const string DryUnit = "dry:";
    private const string InfoRefused = "INFO could not be read: This operation is not available unless admin mode is enabled: INFO";

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_replica_disconnect_or_timeout_restarts_on_the_primary_without_keeping_partial_counts(bool timeout)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var expected = await Runner(kit).RunAsync(Ct);
        var replicas = new List<ScanRecordingServer>();
        var primaries = new List<ScanRecordingServer>();
        var rate = new SlowRate(0, TimeSpan.Zero);
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var failing);
            failing.FailAfter = 1;
            failing.DisconnectOnFailure = !timeout;
            failing.ScanFailure = timeout ? new RedisTimeoutException(CommandFlags.None, "The replica timed out.", CommandStatus.Sent) : null;
            failing.ScanReply = _ => Page("42", kit.Kit.L("ok"));
            replicas.Add(failing);
            var primary = ScanRecordingServer.Over(u.Primary, out var recorded);
            primaries.Add(recorded);
            return u with { Primary = primary, Replica = replica };
        });

        var report = await Runner(kit, units: units, rate: rate).RunAsync(Ct);

        replicas.Should().ContainSingle().Which.Cursors.Should().Equal("0", "42");
        primaries.Should().ContainSingle().Which.Cursors.Should().StartWith("0");
        rate.Reserved.Should().HaveCount(9, "the replica probes one key before the primary probes all eight");
        report.Scanned.Should().Be(expected.Scanned);
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
    }

    [Theory]
    [InlineData(InfoFault.Denied)]
    [InlineData(InfoFault.Refused)]
    public async Task A_replica_that_cannot_be_read_for_its_health_is_left_to_the_primary(InfoFault refusal)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var expected = await Runner(kit).RunAsync(Ct);
        var replicas = new List<ScanRecordingServer>();
        var primaries = new List<ScanRecordingServer>();
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var refusing);
            refusing.Info = refusal;
            replicas.Add(refusing);
            var primary = ScanRecordingServer.Over(u.Primary, out var recorded);
            primaries.Add(recorded);
            return u with { Primary = primary, Replica = replica };
        });

        var report = await Runner(kit, units: units).RunAsync(Ct);

        replicas.Should().ContainSingle().Which.Cursors.Should().BeEmpty("the dry run does not start on a replica it cannot read");
        primaries.Should().ContainSingle().Which.Cursors.Should().NotBeEmpty();
        report.Scanned.Should().Be(expected.Scanned);
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
    }

    [Fact]
    public async Task A_replica_that_denies_INFO_does_not_stop_a_leader_run_whose_primary_reads_fine()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var expected = await Runner(kit).RunAsync(Ct);
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var denying);
            denying.Info = InfoFault.Denied;
            return u with { Replica = replica };
        });
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions());
        var rate = AimdMoveRate.CreateDefault(units, options, kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();

        var run = Runner(kit, rate: rate, units: units, alert: alerts.Add).RunAsync(stopOnFailedRead: true, Ct);

        // The health reads really take a moment, each with a timeout timer that must not fire; the pacing timers of the keys do.
        var healthTimeout = new KeyMoveMoverOptions().HealthTimeout;
        while (!run.IsCompleted)
        {
            var next = kit.Kit.Time.NextTimerAsync(due => due != healthTimeout, Ct);
            if (await Task.WhenAny(run, next) == run)
            {
                break;
            }

            kit.Kit.Time.Advance(await next);
        }

        var report = await run;
        report.Scanned.Should().Be(expected.Scanned, "the run read the healthy primary instead of stopping on the replica");
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
        alerts.Should().NotContain(a => a.Code == "dry_run_paused");
        alerts.Should().ContainSingle(a => a.Code == "health_admin_unavailable");
    }

    [Fact]
    public async Task A_paused_dry_run_reports_the_refused_health_read_while_it_waits()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = new PausedMoveRate(new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), kit.Kit.Clock));
        var alerts = new List<KeyMoveAlert>();

        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);

        alerts.Should().Contain(a => a.Code == "health_admin_unavailable", "the run is paused by a schedule and has not read a key yet");
        rate.Pause = null;
        kit.Kit.Time.Advance(MoverKit.Quick.MoverPollInterval);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);
        (await run).Caches[kit.Kit.Cid].Movable.Should().Be(1);
        alerts.Where(a => a.Code == "health_admin_unavailable").Should().ContainSingle();
    }

    [Fact]
    public async Task A_replica_that_starts_denying_INFO_during_a_pause_is_not_scanned_after_the_wait()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var expected = await Runner(kit).RunAsync(Ct);
        var replicas = new List<ScanRecordingServer>();
        var primaries = new List<ScanRecordingServer>();
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var readable);
            replicas.Add(readable);
            var primary = ScanRecordingServer.Over(u.Primary, out var recorded);
            primaries.Add(recorded);
            return u with { Primary = primary, Replica = replica };
        });
        var rate = new PausedMoveRate(NoLimit.Instance);

        var run = Runner(kit, rate: rate, units: units).RunAsync(Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        replicas.Should().ContainSingle().Which.Cursors.Should().BeEmpty("the run is still waiting on the schedule");

        replicas[0].Info = InfoFault.Denied;
        rate.Pause = null;
        kit.Kit.Time.Advance(MoverKit.Quick.MoverPollInterval);
        while (!run.IsCompleted)
        {
            var next = kit.Kit.Time.NextTimerAsync(_ => true, Ct);
            if (await Task.WhenAny(run, next) == run)
            {
                break;
            }

            kit.Kit.Time.Advance(await next);
        }

        var report = await run;
        replicas[0].Cursors.Should().BeEmpty("the replica was readable when the unit was picked and denied INFO during the wait");
        primaries.Should().ContainSingle().Which.Cursors.Should().NotBeEmpty();
        report.Scanned.Should().Be(expected.Scanned);
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
    }

    [Fact]
    public async Task A_pause_on_the_last_page_of_a_pattern_is_still_followed_by_a_recheck_of_the_replica_before_the_next_scan()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("a1", "b1");
        var cache = CacheOf(kit);
        var space = new RegisteredKeySpace([cache with { InPlacePattern = kit.Kit.L("a*") }, cache with { Name = "second", InPlacePattern = kit.Kit.L("b*"), OwnsInPlace = _ => false, OwnsStandard = _ => false }], kit.Kit.N(string.Empty));
        KeyInventory.SourcePatterns(space, kit.Kit.Group, MoveSide.InPlace, []).Should().HaveCount(2);
        var expected = await Runner(kit, space: space).RunAsync(Ct);
        var rate = new PausedMoveRate(NoLimit.Instance) { Pause = null };
        var replicas = new List<ScanRecordingServer>();
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var denying);
            var scans = 0;
            denying.ScanReply = _ =>
            {
                // The first scan is the last page of its pattern; the key it returns is inventoried under a pause, and the replica stops answering INFO in the meantime.
                if (Interlocked.Increment(ref scans) == 1)
                {
                    rate.Pause = "schedule";
                    denying.Info = InfoFault.Denied;
                }

                return Page("0", kit.Kit.L("a1"));
            };
            replicas.Add(denying);
            return u with { Replica = replica };
        });

        var run = Runner(kit, rate: rate, units: units, space: space).RunAsync(Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        rate.Pause = null;
        await DriveAsync(kit, rate, run);

        var report = await run;
        replicas.Should().ContainSingle().Which.Cursors.Should().ContainSingle("the pause ended with the first page, and the next pattern was not sent to a replica that refuses INFO");
        report.Scanned.Should().Be(expected.Scanned);
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
    }

    [Fact]
    public async Task A_pause_that_begins_while_the_replica_is_read_again_is_waited_out_before_the_scan()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var expected = await Runner(kit).RunAsync(Ct);
        var rate = new PausedMoveRate(NoLimit.Instance);
        var scannedPaused = false;
        var armed = false;
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var probed);
            probed.OnInfo = () =>
            {
                // The read after the first wait: the schedule closes again while it is pending.
                if (armed)
                {
                    armed = false;
                    rate.Pause = "schedule";
                }
            };
            probed.ScanReply = _ =>
            {
                scannedPaused |= rate.Pause is not null;
                return null!;
            };
            return u with { Replica = replica };
        });

        var run = Runner(kit, rate: rate, units: units).RunAsync(Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        rate.Pause = null;
        armed = true;
        await DriveAsync(kit, rate, run);

        var report = await run;
        scannedPaused.Should().BeFalse("a scan is not sent while a schedule window is closed, even one that closed during the read of the replica");
        report.Scanned.Should().Be(expected.Scanned);
        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(Counts(expected, kit.Kit.Cid));
    }

    [Fact]
    public async Task A_primary_scan_that_fails_fails_the_run_without_a_retry()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var primaries = new List<ScanRecordingServer>();
        var units = new ProxyUnits(kit.Units, u =>
        {
            var primary = ScanRecordingServer.Over(u.Primary, out var failing);
            failing.Fail = true;
            primaries.Add(failing);
            return u with { Primary = primary, Replica = null };
        });

        var run = async () => await Runner(kit, units: units).RunAsync(Ct);

        await run.Should().ThrowAsync<RedisException>();
        primaries.Should().ContainSingle().Which.Cursors.Should().ContainSingle("a unit with no replica is not tried twice");
    }

    [Fact]
    public async Task A_unit_whose_replica_and_primary_both_fail_fails_the_run()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var failingReplica);
            failingReplica.Fail = true;
            var primary = ScanRecordingServer.Over(u.Primary, out var failingPrimary);
            failingPrimary.Fail = true;
            return u with { Primary = primary, Replica = replica };
        });

        var run = async () => await Runner(kit, units: units).RunAsync(Ct);

        await run.Should().ThrowAsync<RedisException>();
    }

    [Fact]
    public async Task A_connector_prefix_the_data_view_applies_is_not_applied_again_to_the_scanned_keys()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var prefix = $"p{kit.Kit.Unique}:";
        await kit.Db.StringSetAsync(prefix + kit.Kit.L("a"), "v");
        await kit.Db.StringSetAsync(prefix + kit.Kit.L("b"), "v");
        var data = kit.Kit.Plane.Held!;
        kit.Kit.Plane.Held = data with { Db = data.Db.WithKeyPrefix(prefix) };

        var report = await new DryRunner(kit.Kit.Group, kit.Kit.Plane, kit.Space, new Dictionary<string, IMoveTarget>(), kit.Units, prefix, NoLimit.Instance, kit.Kit.Clock, MoverKit.Quick).RunAsync(Ct);

        report.Scanned.Should().Be(2);
    }

    [Fact]
    public async Task Every_class_of_a_cache_is_counted_exactly()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);

        var report = await Runner(kit).RunAsync(Ct);

        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(new Dictionary<string, long>
        {
            [DryRunClasses.Movable] = 2,
            [DryRunClasses.ShortTtl] = 1,
            [DryRunClasses.TooLarge] = 1,
            [DryRunClasses.Expired] = 1,
            [DryRunClasses.Unreadable] = 1,
            [DryRunClasses.Unmappable] = 1,
            [DryRunClasses.Duplicate] = 1,
            [DryRunClasses.NullNotCached] = 1,
        });
        report.Caches.Should().ContainSingle();
        report.Scanned.Should().Be(9);
        report.Units.Should().Be((await kit.UnitIdsAsync()).Length);
        report.Summary().Should().Be("movable=2,duplicate=1,expired=1,null_not_cached=1,short_ttl=1,too_large=1,unmappable=1,unreadable=1");
    }

    // Live versions with no origin share the standard key, so the mover leaves it where it is and the group cannot go back.
    [Theory]
    [InlineData(true, DryRunClasses.NoReverse)]
    [InlineData(false, DryRunClasses.Movable)]
    public async Task A_reverse_dry_run_counts_the_keys_its_mover_refuses_apart(bool shared, string expected)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["a"] = ("v", null), ["b"] = ("v", null) });
        kit.Kit.Plane.CanShare = _ => shared;

        var report = await new DryRunner(kit.Kit.Group, kit.Kit.Plane, kit.Space, new Dictionary<string, IMoveTarget> { [kit.Target.CacheId] = kit.Target }, kit.Units, string.Empty, NoLimit.Instance, kit.Kit.Clock, MoverKit.Quick, side: MoveSide.Standard).RunAsync(Ct);

        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(new Dictionary<string, long> { [expected] = 2 });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_key_only_caches_of_other_groups_own_is_left_out_of_the_report(bool standard)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = new Dictionary<string, (string Value, TimeSpan? Ttl)> { ["a1"] = ("v", null), ["b1"] = ("v", null), ["b2"] = ("v", null), ["s1"] = ("v", null) };
        await (standard ? kit.SeedStandardAsync(keys) : kit.SeedAsync(keys));
        static bool Mine(string key) => key.EndsWith("a1", StringComparison.Ordinal) || key.EndsWith("s1", StringComparison.Ordinal);
        static bool Theirs(string key) => key.EndsWith("b1", StringComparison.Ordinal) || key.EndsWith("b2", StringComparison.Ordinal) || key.EndsWith("s1", StringComparison.Ordinal);
        static bool AlsoTheirs(string key) => key.EndsWith("b2", StringComparison.Ordinal);
        var mine = CacheOf(kit) with { OwnsInPlace = Mine, OwnsStandard = Mine };
        var theirs = mine with { Name = kit.Kit.Cid + "x", Group = kit.Kit.Group + "x", OwnsInPlace = Theirs, OwnsStandard = Theirs };
        var third = theirs with { Name = kit.Kit.Cid + "y", Group = kit.Kit.Group + "y", OwnsInPlace = AlsoTheirs, OwnsStandard = AlsoTheirs };
        var space = new RegisteredKeySpace([mine, theirs, third], kit.Kit.N(string.Empty));
        var alerts = new List<KeyMoveAlert>();

        var report = await Runner(kit, space: space, alert: alerts.Add, side: standard ? MoveSide.Standard : MoveSide.InPlace).RunAsync(Ct);

        report.Scanned.Should().Be(2);
        report.Caches.Keys.Should().BeEquivalentTo(mine.Name, mine.Name + "+" + theirs.Name);
        Counts(report, mine.Name).Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.Movable] = 1 });
        Counts(report, mine.Name + "+" + theirs.Name).Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.Ambiguous] = 1 });
        new DryRunStamp(kit.Kit.Clock.GetUtcNow(), 0, report.Summary()).Unsettled.Should().Be("ambiguous=1");
        alerts.Should().NotContain(a => a.Detail.Contains("b1") || a.Detail.Contains("b2"));
    }

    [Fact]
    public async Task Keys_no_cache_claims_or_two_claim_or_no_target_serves_are_counted_under_their_own_ids()
    {
        await using var kit = await MoverKit.CreateAsync(fixture, twoOwners: true);
        await kit.SeedAsync("a1", "a2", "s1", "b1", "ok");

        var report = await Runner(kit).RunAsync(Ct);

        Counts(report, kit.Kit.Cid).Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.Movable] = 2 });
        Counts(report, kit.Kit.Cid + "+" + kit.Kit.Cid + "b").Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.Ambiguous] = 1 });
        Counts(report, kit.Kit.Cid + "b").Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.NoTarget] = 1 });
        Counts(report, string.Empty).Should().BeEquivalentTo(new Dictionary<string, long> { [DryRunClasses.ExpectedUnmapped] = 1 });
        report.Scanned.Should().Be(5);
        var unowned = report.Fields().Single(f => f.Key.EndsWith(":" + DryRunClasses.ExpectedUnmapped, StringComparison.Ordinal));
        var cacheId = unowned.Key.Split(':')[0];
        var validate = () => MoveKeyNames.ValidateName(cacheId, nameof(cacheId));
        validate.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task A_key_matched_by_two_scan_patterns_is_counted_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("a1", "b1");
        var cache = CacheOf(kit);
        var overlapping = cache with { Name = "overlap", InPlacePattern = kit.Kit.L("a[12]"), OwnsInPlace = _ => false, OwnsStandard = _ => false };
        var space = new RegisteredKeySpace([cache, overlapping], kit.Kit.N(string.Empty));

        KeyInventory.SourcePatterns(space, kit.Kit.Group, MoveSide.InPlace, []).Should().Equal(cache.InPlacePattern);
        var report = await Runner(kit, space: space).RunAsync(Ct);

        report.Scanned.Should().Be(2);
        report.Caches[kit.Kit.Cid].Movable.Should().Be(2);
    }

    [Theory]
    [InlineData("team:a*", "team:*")]
    [InlineData("team:a*", "team:b*")]
    [InlineData("team:[ab]*", "team:a*")]
    [InlineData(@"team:\**", "team:other*")]
    [InlineData("team:exact", "team:exactly")]
    public void Scan_plans_keep_patterns_without_a_covering_literal_prefix(string first, string second) =>
        GlobPatterns.RemoveCovered([first, second]).Should().Equal(first, second);

    [Fact]
    public async Task A_hash_cache_key_is_counted_without_probing_its_value()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var cache = CacheOf(kit) with { Kind = KeyMoveKind.Hash };
        var space = new RegisteredKeySpace([cache], kit.Kit.N(string.Empty));
        await kit.Db.HashSetAsync(kit.Kit.L("key"), "field", "value");
        var rate = new SlowRate(0, TimeSpan.Zero);

        var report = await Runner(kit, space: space, rate: rate, targets: new Dictionary<string, IMoveTarget>()).RunAsync(Ct);

        report.Scanned.Should().Be(1);
        Counts(report, kit.Kit.Cid).Should().ContainSingle().Which.Should().Be(KeyValuePair.Create("hash", 1L));
        rate.Reserved.Should().BeEmpty();
    }

    [Fact]
    public async Task Nothing_in_Redis_changes()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await SeedEveryClassAsync(kit);
        var before = await DumpAsync(kit);

        await Runner(kit).RunAsync(Ct);

        (await DumpAsync(kit)).Should().BeEquivalentTo(before);
        (await kit.Db.KeyExistsAsync(kit.Kit.Names.Progress(kit.Kit.Group))).Should().BeFalse();
    }

    [Fact]
    public async Task Past_the_decode_cap_one_key_in_every_few_is_decoded_and_the_counts_stay_exact()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(1, 8).Select(i => "k" + i)]);

        var report = await Runner(kit, options: new DryRunOptions { DecodeCap = 2, SampleEvery = 3 }).RunAsync(Ct);

        var cache = report.Caches[kit.Kit.Cid];
        cache.Decoded.Should().Be(4);
        cache.Sampled.Should().BeTrue();
        cache.Movable.Should().Be(8);
        cache.EncodedKeys.Should().Be(4);
    }

    [Fact]
    public async Task A_cache_decoded_in_full_is_not_sampled()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("k1", "k2", "k3");

        var report = await Runner(kit).RunAsync(Ct);

        report.Caches[kit.Kit.Cid].Sampled.Should().BeFalse();
        report.Caches[kit.Kit.Cid].Decoded.Should().Be(3);
    }

    [Fact]
    public async Task The_sizes_fall_in_five_buckets_of_the_value_on_the_in_place_side()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var sizes = new[] { 10, 2_000, 20_000, 300_000, 2_000_000 };
        await kit.SeedAsync(sizes.ToDictionary(n => "k" + n, n => (new string('x', n), (TimeSpan?)null)));

        var report = await Runner(kit).RunAsync(Ct);

        var cache = report.Caches[kit.Kit.Cid];
        cache.Sizes.Should().Equal(1, 1, 1, 1, 1);
        cache.SourceBytes.Should().Be(sizes.Sum());
    }

    [Fact]
    public async Task The_estimate_is_the_mean_encoded_size_of_the_sample_times_the_movable_keys()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(Enumerable.Range(1, 4).ToDictionary(i => "k" + i, i => (new string('x', 10), (TimeSpan?)null)));

        var report = await Runner(kit, options: new DryRunOptions { DecodeCap = 1, SampleEvery = 100 }).RunAsync(Ct);

        report.Caches[kit.Kit.Cid].Decoded.Should().Be(1);
        report.EstimatedStandardBytes.Should().Be(40);
    }

    [Fact]
    public async Task The_keys_per_second_estimate_includes_probes_that_cannot_move()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(new Dictionary<string, (string, TimeSpan?)> { ["short"] = ("v", TimeSpan.FromMinutes(1)) });

        var report = await Runner(kit).RunAsync(Ct);

        report.EstimatedStandardBytes.Should().Be(0);
        report.EstimatedDuration.Should().Be(TimeSpan.FromMilliseconds(1));
    }

    [Fact]
    public async Task With_no_encoded_sample_the_estimate_uses_only_movable_source_bytes()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(new Dictionary<string, (string, TimeSpan?)>
        {
            ["movable"] = ("movable", null),
            ["short"] = ("short", TimeSpan.FromMinutes(1)),
        });

        var report = await Runner(kit, options: new DryRunOptions { DecodeCap = 0, SampleEvery = 3 }).RunAsync(Ct);

        report.Caches[kit.Kit.Cid].EncodedKeys.Should().Be(0);
        report.EstimatedStandardBytes.Should().Be(7);
    }

    [Theory]
    [InlineData(-1, 1, nameof(DryRunOptions.DecodeCap))]
    [InlineData(0, 0, nameof(DryRunOptions.SampleEvery))]
    public async Task Invalid_sampling_options_are_rejected_before_the_scan(int cap, int every, string option)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var construct = () => Runner(kit, options: new DryRunOptions { DecodeCap = cap, SampleEvery = every });

        construct.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("options").WithMessage($"*{option}*");
    }

    [Fact]
    public async Task Only_a_value_that_was_read_and_decoded_counts_an_empty_value_has_a_bucket_and_a_gone_key_is_skipped()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("empty"), "");
        var units = new ProxyUnits(kit.Units, u =>
        {
            var server = ScanRecordingServer.Over(u.Primary, out var recorder);
            recorder.ScanReply = _ => Page("0", kit.Kit.L("empty"), kit.Kit.L("gone"));
            return u with { Primary = server, Replica = null };
        });

        var cache = (await Runner(kit, units: units).RunAsync(Ct)).Caches[kit.Kit.Cid];

        cache.Counts.Should().NotContainKey(DryRunClasses.Absent, "a key that is gone when its type is read is not inventoried, as in the drain");
        cache.Decoded.Should().Be(1);
        cache.Sizes.Should().Equal(1, 0, 0, 0, 0);
    }

    [Theory]
    [InlineData(2, 1000, 2)]
    [InlineData(1000, 10, 4)]
    public async Task The_duration_is_the_slower_of_the_keys_and_the_bytes_at_the_starting_rate_shared_by_the_units(double keysPerSecond, double bytesPerSecond, double seconds)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(Enumerable.Range(1, 4).ToDictionary(i => "k" + i, i => (new string('x', 10), (TimeSpan?)null)));
        var rates = new KeyMoveMoverOptions { StartKeysPerSecond = keysPerSecond, StartBytesPerSecond = bytesPerSecond };

        var report = await Runner(kit, rates: rates).RunAsync(Ct);

        report.EstimatedDuration.Should().Be(TimeSpan.FromSeconds(seconds / Math.Max(report.Units, 1)));
    }

    [Fact]
    public async Task A_rate_that_pauses_and_waits_delays_the_run_and_the_report_is_complete()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var kit = await MoverKit.CreateAsync(fixture, clock: clock);
        await kit.SeedAsync("k1", "k2", "k3");
        var unit = (await kit.Units.ListAsync(Ct)).Should().ContainSingle().Subject;
        var server = ScanRecordingServer.Over(unit.Primary, out var recorder);
        var units = new ProxyUnits(kit.Units, u => u with { Primary = server, Replica = null });
        const int pauses = 5;
        var rate = new SlowRate(pauses, wait: TimeSpan.FromMilliseconds(50));
        var run = Runner(kit, rate: rate, units: units).RunAsync(Ct);
        for (var i = 0; i < pauses + 3; i++)
        {
            var delay = await clock.NextTimerWhileRunningAsync(run, Ct);
            delay.Should().Be(i < pauses ? MoverKit.Quick.MoverPollInterval : TimeSpan.FromMilliseconds(50));
            if (run.IsCompleted)
            {
                await run;
                Assert.Fail("The dry run completed before the expected timer elapsed.");
            }

            clock.Advance(delay);
        }
        var report = await run;

        clock.GetTimestamp().Should().Be((MoverKit.Quick.MoverPollInterval * pauses + TimeSpan.FromMilliseconds(150)).Ticks);
        report.Caches[kit.Kit.Cid].Movable.Should().Be(3);
        rate.PauseCalls.Should().Be(pauses + recorder.Cursors.Count + 3);
        rate.Reserved.Should().Equal(4L, 4L, 4L);
    }

    [Fact]
    public async Task A_pause_before_a_probe_gives_it_no_slot_that_began_before_it()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("k1", "k2", "k3");
        var rates = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions { StartKeysPerSecond = 100, MaxKeysPerSecond = 100, StartBytesPerSecond = 1e15, MaxBytesPerSecond = 1e15 });
        var rate = new MoverPaceTests.HeldAfterPayment(new AimdMoveRate(new MoveRateTests.FakeHealth(), rates, kit.Kit.Time.Manual), kit.Kit.Time.Manual, heldReservation: 0);

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var run = Runner(kit, rate: rate).RunAsync(Ct);
        for (var i = 0; i < 1_000; i++)
        {
            var timer = kit.Kit.Time.NextTimerAsync(stop.Token).AsTask();
            if (await Task.WhenAny(timer, run) != timer)
            {
                await stop.CancelAsync();
                break;
            }

            kit.Kit.Time.Advance(await timer);
        }

        await run;
        rate.Reserved.Should().Equal([TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(10)], "a probe's slot begins when the probe does, not while the run was paused before it");
    }

    [Fact]
    public async Task A_paused_rate_holds_the_first_scan_and_pages_use_the_configured_interval()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await MoverKit.CreateAsync(fixture, clock: clock);
        var unit = (await kit.Units.ListAsync(Ct)).Should().ContainSingle().Subject;
        var server = ScanRecordingServer.Over(unit.Primary, out var recorder);
        recorder.ScanReply = cursor => Page(cursor == "0" ? "42" : "0");
        var units = new ProxyUnits(kit.Units, u => u with { Primary = server, Replica = null });
        var rate = new SlowRate(1, TimeSpan.Zero);
        var interval = TimeSpan.FromSeconds(1);
        var options = MoverKit.Quick with { MinScanInterval = interval };
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var run = Runner(kit, rate: rate, units: units, moverOptions: options).RunAsync(stop.Token);

        async Task<TimeSpan> NextTimerAsync()
        {
            var timer = clock.NextTimerAsync(stop.Token).AsTask();
            (await Task.WhenAny(run, timer)).Should().BeSameAs(timer);
            return await timer;
        }

        try
        {
            (await NextTimerAsync()).Should().Be(options.MoverPollInterval);
            recorder.Cursors.Should().BeEmpty();
            clock.Advance(options.MoverPollInterval);

            (await NextTimerAsync()).Should().Be(interval);
            recorder.Cursors.Should().Equal("0");
            clock.Advance(interval - TimeSpan.FromMilliseconds(1));
            recorder.Cursors.Should().Equal("0");
            clock.Advance(TimeSpan.FromMilliseconds(1));

            (await run).Scanned.Should().Be(0);
            recorder.Cursors.Should().Equal("0", "42");
        }
        finally
        {
            await stop.CancelAsync();
        }
    }

    [Fact]
    public async Task A_dry_run_does_not_replace_the_movers_pending_reservation_for_the_unit()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var unit = (await kit.UnitIdsAsync()).Should().ContainSingle().Subject;
        var rateClock = new ManualTimeProvider(kit.Kit.Time.GetUtcNow());
        var rate = new AimdMoveRate(new MoveRateTests.FakeHealth(), new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rateClock);
        var pending = rate.Reserve(unit, 50, 0);

        var run = Runner(kit, rate: rate).RunAsync(Ct);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);
        await run;

        rate.Remaining(unit).Should().Be(pending);
        rate.Remaining("dry:" + unit).Should().Be(TimeSpan.FromMilliseconds(1));
    }

    [Fact]
    public async Task Each_run_reads_at_the_starting_rate_in_force_when_it_begins_after_a_reload()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var unit = (await kit.UnitIdsAsync()).Should().ContainSingle().Subject;
        var rates = new KeyMoveMoverOptions();
        var rate = new AimdMoveRate(new MoveRateTests.FakeHealth(), new StaticOptionsMonitor<KeyMoveMoverOptions>(rates), new ManualTimeProvider(kit.Kit.Time.GetUtcNow()));
        await DryRunAsync(kit, rate);

        rates.StartKeysPerSecond = 2;
        await DryRunAsync(kit, rate);

        rate.RateOf(DryUnit + unit).KeysPerSecond.Should().Be(2);
        rate.Remaining(DryUnit + unit).Should().Be(TimeSpan.FromMilliseconds(500), "the run read its key at the starting rate it estimates with");
    }

    [Fact]
    public async Task A_leader_run_stops_at_once_when_the_health_read_fails_and_says_why()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var health = new MoveRateTests.FakeHealth { Next = () => throw new InvalidOperationException(InfoRefused) };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();

        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(stopOnFailedRead: true, Ct);

        // A run that waited instead would park on the poll timer, and the read would return rather than throw.
        var parked = () => kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        (await parked.Should().ThrowAsync<DryRunPausedException>()).Which.Message.Should().Be("red: health unavailable: " + InfoRefused);
        alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new { Code = "dry_run_paused", Detail = "red: health unavailable: " + InfoRefused });
    }

    [Fact]
    public async Task The_leader_dry_run_of_the_service_stops_on_a_failed_health_read()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var health = new MoveRateTests.FakeHealth { Next = () => throw new InvalidOperationException(InfoRefused) };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), kit.Kit.Clock);
        var service = new DryRunService(null!, null!, (_, _) => Runner(kit, rate: rate), kit.Kit.Clock);

        // The run ends before the store is touched, so the service needs neither a store nor a fence.
        var run = service.RunBeforeStartAsync(null!, kit.Kit.Group, "id", null!, Ct);

        var parked = () => kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        await parked.Should().ThrowAsync<DryRunPausedException>();
    }

    [Fact]
    public async Task A_leader_run_waits_out_a_red_reading_and_alerts_once_however_its_text_changes()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var rates = new KeyMoveMoverOptions();
        var reads = 0;
        var health = new MoveRateTests.FakeHealth { Next = () => new KeyMoveHealth(KeyMoveHealthState.Red, $"cpu {90 + ++reads}% on u1") };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(rates), kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();
        var poll = rates.EvaluationInterval > MoverKit.Quick.MoverPollInterval ? rates.EvaluationInterval : MoverKit.Quick.MoverPollInterval;

        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(stopOnFailedRead: true, Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        for (var read = 1; read <= 3; read++)
        {
            health.Reads.Should().Be(read);
            kit.Kit.Time.Advance(poll);
            await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        }

        health.Next = null;
        kit.Kit.Time.Advance(poll);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);

        (await run).Caches[kit.Kit.Cid].Movable.Should().Be(1);
        alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new { Code = "dry_run_paused", Detail = "red" });
    }

    [Fact]
    public async Task A_leader_run_does_not_stop_for_a_health_read_the_client_refuses_for_want_of_admin_mode_and_alerts_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();

        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(stopOnFailedRead: true, Ct);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);

        (await run).Caches[kit.Kit.Cid].Movable.Should().Be(1, "the run read its key at the start rate instead of stopping");
        alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new { Code = "health_admin_unavailable", Detail = AimdMoveRate.AdminUnavailableDetail });
    }

    [Fact]
    public async Task The_dry_run_and_the_mover_of_one_group_share_one_alert_for_a_refused_health_read()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var health = new MoveRateTests.FakeHealth { Next = () => throw new RedisCommandException("This operation is not available unless admin mode is enabled: INFO") };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();
        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(stopOnFailedRead: true, Ct);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);
        await run;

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

        alerts.Should().ContainSingle(alert => alert.Code == "health_admin_unavailable");
        kit.Kit.Plane.Alerts.Should().NotContain(alert => alert.Code == "health_admin_unavailable", "the dry run named the hold of the group already");
    }

    [Fact]
    public async Task A_diagnostic_run_alerts_once_while_the_health_read_fails_and_finishes_once_it_reads()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var rates = new KeyMoveMoverOptions();
        var health = new MoveRateTests.FakeHealth { Next = () => throw new InvalidOperationException(InfoRefused) };
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(rates), kit.Kit.Clock);
        var alerts = new List<KeyMoveAlert>();

        var poll = rates.EvaluationInterval > MoverKit.Quick.MoverPollInterval ? rates.EvaluationInterval : MoverKit.Quick.MoverPollInterval;
        var run = Runner(kit, rate: rate, alert: alerts.Add).RunAsync(Ct);
        await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        for (var reads = 1; reads <= 3; reads++)
        {
            health.Reads.Should().Be(reads);
            kit.Kit.Time.Advance(poll);
            await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        }

        run.IsCompleted.Should().BeFalse();
        health.Next = null;
        kit.Kit.Time.Advance(poll);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);

        (await run).Caches[kit.Kit.Cid].Movable.Should().Be(1);
        alerts.Where(a => a.Code == "dry_run_paused").Should().ContainSingle().Which.Detail.Should().Be("red: health unavailable: " + InfoRefused);
    }

    [Fact]
    public async Task A_run_after_an_amber_reading_starts_again_at_the_starting_rate()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("key");
        var unit = (await kit.UnitIdsAsync()).Should().ContainSingle().Subject;
        var health = new MoveRateTests.FakeHealth();
        var rateClock = new ManualTimeProvider(kit.Kit.Time.GetUtcNow());
        var rate = new AimdMoveRate(health, new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions()), rateClock);
        await DryRunAsync(kit, rate);
        health.State = KeyMoveHealthState.Amber;
        rateClock.Advance(new KeyMoveMoverOptions().EvaluationInterval);
        await rate.PauseReasonAsync(unit, Ct);
        rate.RateOf(DryUnit + unit).KeysPerSecond.Should().Be(500);

        health.State = KeyMoveHealthState.Green;
        await DryRunAsync(kit, rate);

        rate.RateOf(DryUnit + unit).KeysPerSecond.Should().Be(1000, "an amber slows a run while it reads, and the next run starts again at the starting rate");
    }

    [Fact]
    public async Task A_run_uses_the_data_view_whose_connection_it_checked()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var plane = kit.Kit.Plane;
        plane.Data = plane.Held! with
        {
            IsConnected = () =>
            {
                plane.Data = null;
                return true;
            },
        };

        var report = await Runner(kit).RunAsync(Ct);

        report.Scanned.Should().Be(0);
    }

    [Fact]
    public async Task A_run_waits_for_the_data_view_to_connect()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("k1");
        kit.Kit.Connected = false;

        var run = Runner(kit).RunAsync(Ct);
        var poll = await kit.Kit.Time.NextTimerWhileRunningAsync(run, Ct);
        run.IsCompleted.Should().BeFalse();
        kit.Kit.Connected = true;
        kit.Kit.Time.Advance(poll);

        (await run).Caches[kit.Kit.Cid].Movable.Should().Be(1);
    }

    [Theory]
    [InlineData("k", "vv", 0, DryRunClasses.Movable, true)]
    [InlineData("k", "vv", 0, DryRunClasses.Movable, false)]
    [InlineData("k", "vv", 1, DryRunClasses.ShortTtl, true)]
    [InlineData("k", "vv", 1, DryRunClasses.ShortTtl, false)]
    [InlineData("k", "exp:1", 0, DryRunClasses.Expired, true)]
    [InlineData("k", "big:1", 0, DryRunClasses.TooLarge, true)]
    [InlineData("k", "junk:1", 0, DryRunClasses.Unreadable, true)]
    [InlineData("k", "null:1", 0, DryRunClasses.NullNotCached, true)]
    [InlineData("k", "junk:1", 0, DryRunClasses.Movable, false)]
    public async Task A_probe_classifies_a_key_and_measures_it_only_when_it_decodes(string key, string value, int ttlMinutes, string expected, bool decode)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync(new Dictionary<string, (string, TimeSpan?)> { [key] = (value, ttlMinutes == 0 ? null : TimeSpan.FromMinutes(ttlMinutes)) });

        var probe = await kit.Target.ProbeAsync(key, IGroupKeySpace.DefaultMoveMinTtl, decode, Ct);

        probe.Class.Should().Be(expected);
        probe.SourceBytes.Should().Be(value.Length);
        probe.EncodedBytes.Should().Be(decode && expected == DryRunClasses.Movable ? value.Length : null);
    }

    [Fact]
    public async Task A_probe_of_a_key_the_cache_does_not_map_is_unmappable()
    {
        await using var kit = await MoverKit.CreateAsync(
            fixture,
            source: k => new InPlaceMoveSide<Item>(k.Kit.Plane, k.Kit.Group, k.Kit.L, ItemCodec.Instance, key => !key.StartsWith("weird:", StringComparison.Ordinal), k.Kit.Clock));
        await kit.Db.StringSetAsync(kit.Kit.L("weird:1"), "vv");

        var probe = await kit.Target.ProbeAsync("weird:1", TimeSpan.Zero, true, Ct);

        probe.Should().Be(new DryRunProbe(DryRunClasses.Unmappable, 2, null, Decoded: true));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_probe_of_a_key_N_holds_is_a_duplicate(bool decode)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "vv");
        await kit.Db.StringSetAsync(kit.Kit.N("k"), "n");

        var probe = await kit.Target.ProbeAsync("k", TimeSpan.Zero, decode, Ct);

        probe.Class.Should().Be(DryRunClasses.Duplicate);
        probe.SourceBytes.Should().Be(2);
        probe.EncodedBytes.Should().BeGreaterThan(0, "the copy that replaces the standard key is measured, sampled or not");
        probe.Decoded.Should().BeTrue("a duplicate is decoded, so one that decoding rejects is not counted as a copy");
    }

    [Fact]
    public async Task A_duplicate_that_decoding_rejects_is_not_a_duplicate()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "junk:1");
        await kit.Db.StringSetAsync(kit.Kit.N("k"), "n");

        var probe = await kit.Target.ProbeAsync("k", TimeSpan.Zero, false, Ct);

        probe.Class.Should().Be(DryRunClasses.Unreadable, "a sample that was not decoded would have counted it as a copy");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(100)]
    public async Task Duplicates_that_are_large_give_the_estimate_their_own_size_whatever_the_sample(int decodeCap)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("small"), "v");
        for (var n = 0; n < 5; n++)
        {
            await kit.Db.StringSetAsync(kit.Kit.L("big" + n), new string('x', 10_000));
            await kit.Db.StringSetAsync(kit.Kit.N("big" + n), "old");
        }

        var report = await Runner(kit, options: new DryRunOptions { DecodeCap = decodeCap, SampleEvery = 1000 }).RunAsync(Ct);

        report.Caches[kit.Kit.Cid].Counts[DryRunClasses.Duplicate].Should().Be(5);
        report.EstimatedStandardBytes.Should().BeGreaterThan(40_000, "five copies of 10 KB each follow the purge of their standard keys");
    }

    [Fact]
    public async Task A_key_a_scan_returns_twice_counts_once_when_the_run_asks_for_distinct_keys()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("a"), "vv");
        var units = new ProxyUnits(kit.Units, u =>
        {
            var server = ScanRecordingServer.Over(u.Primary, out var recorder);
            recorder.ScanReply = _ => Page("0", kit.Kit.L("a"), kit.Kit.L("a"));
            return u with { Primary = server, Replica = null };
        });

        var plain = await Runner(kit, units: units).RunAsync(Ct);
        var distinct = await Runner(kit, units: units, distinctKeys: true).RunAsync(Ct);

        plain.Caches[kit.Kit.Cid].Movable.Should().Be(2, "a run that is not asked for distinct keys counts what the scan returns");
        distinct.Caches[kit.Kit.Cid].Movable.Should().Be(1);
        distinct.Scanned.Should().Be(1);
        plain.Summary().Should().NotContain(DryRunStamp.DistinctSource);
        distinct.Summary().Should().Be($"movable=1,{DryRunStamp.DistinctSource}=1");
    }

    [Fact]
    public async Task A_key_two_primaries_return_counts_once_when_the_run_asks_for_distinct_keys()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("a"), "vv");
        var units = new SplitUnits(kit.Units, u =>
        {
            var server = ScanRecordingServer.Over(u.Primary, out var recorder);
            recorder.ScanReply = _ => Page("0", kit.Kit.L("a"));
            return u with { Primary = server, Replica = null };
        });

        var plain = await Runner(kit, units: units).RunAsync(Ct);
        var distinct = await Runner(kit, units: units, distinctKeys: true).RunAsync(Ct);

        plain.Caches[kit.Kit.Cid].Movable.Should().Be(2, "a run that is not asked for distinct keys counts what each primary returns");
        distinct.Caches[kit.Kit.Cid].Movable.Should().Be(1, "a key that moved between primaries during the scan is one key");
        distinct.Scanned.Should().Be(1);
    }

    [Fact]
    public async Task A_unit_that_starts_again_on_its_primary_counts_the_keys_its_replica_returned_once()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("ok"), "vv");
        var units = new ProxyUnits(kit.Units, u =>
        {
            var replica = ScanRecordingServer.Over(u.Primary, out var failing);
            failing.FailAfter = 1;
            failing.DisconnectOnFailure = true;
            failing.ScanReply = _ => Page("42", kit.Kit.L("ok"));
            return u with { Replica = replica };
        });

        var report = await Runner(kit, units: units, distinctKeys: true).RunAsync(Ct);

        report.Caches[kit.Kit.Cid].Movable.Should().Be(1, "the primary reads again the key the failed replica pass returned");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_short_lived_source_is_classified_before_a_duplicate_destination(bool decode)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("key"), "value", TimeSpan.FromMinutes(1));
        await kit.Db.StringSetAsync(kit.Kit.N("key"), "standard");

        var probe = await kit.Target.ProbeAsync("key", Hour, decode, Ct);

        probe.Class.Should().Be(DryRunClasses.ShortTtl);
    }

    [Fact]
    public async Task An_oversized_source_is_too_large_even_without_decoding()
    {
        await using var kit = await MoverKit.CreateAsync(fixture, moveOptions: new KeyMoveOptions { MaxValueBytes = 3 });
        await kit.Db.StringSetAsync(kit.Kit.L("key"), "four");

        var probe = await kit.Target.ProbeAsync("key", TimeSpan.Zero, decode: false, Ct);

        probe.Class.Should().Be(DryRunClasses.TooLarge);
    }

    [Fact]
    public async Task A_probe_of_a_key_L_does_not_hold_is_absent()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);

        var probe = await kit.Target.ProbeAsync("none", TimeSpan.Zero, true, Ct);

        probe.Should().Be(new DryRunProbe(DryRunClasses.Absent, null, null));
    }

    [Fact]
    public async Task A_probe_of_a_key_that_is_not_a_string_is_unreadable()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.ListRightPushAsync(kit.Kit.L("k"), "x");

        var probe = await kit.Target.ProbeAsync("k", TimeSpan.Zero, true, Ct);

        probe.Class.Should().Be(DryRunClasses.Unreadable);
    }

    [Fact]
    public async Task A_probe_with_no_connection_is_unavailable()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "vv");
        kit.Kit.Connected = false;

        var probe = await kit.Target.ProbeAsync("k", TimeSpan.Zero, true, Ct);

        probe.Class.Should().Be(DryRunClasses.Unavailable);
    }

    [Fact]
    public async Task A_probe_of_a_NoOrigin_cache_ignores_the_minimum_life()
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true);
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "vv", TimeSpan.FromMinutes(1));

        var probe = await kit.Target.ProbeAsync("k", Hour, true, Ct);

        probe.Class.Should().Be(DryRunClasses.Movable);
    }

    [Fact]
    public async Task The_leaders_start_dry_run_reports_the_movable_keys_by_cache()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        using var reader = new ProgressReader("group", kit.Kit.Group);
        await kit.SeedAsync("k0", "k1");
        var store = new StateStore(kit.Db, kit.Kit.Names, kit.Kit.Scripts, null!, kit.Kit.Clock);
        var caches = StateRecord.EncodeCaches([kit.Kit.Cid]);
        (await kit.Kit.Scripts.InitAsync(kit.Kit.Names.State(kit.Kit.Group), caches, StateRecord.HashOfCaches(caches), 0, 1)).Code.Should().Be(MoveScripts.StateCreated);
        var id = (await store.ReadAsync(kit.Kit.Group, Ct))!.Id;
        var fence = new LeaseFence(kit.Kit.Names.Lead(kit.Kit.Group), "leader");
        await kit.Db.StringSetAsync(fence.Key, fence.Token);
        var setup = new KeyMoveSetup([], null!, null!, kit.Space, null, string.Empty);
        var service = new DryRunService(setup, null!, (_, _) => Runner(kit), kit.Kit.Clock);

        (await service.RunBeforeStartAsync(store, kit.Kit.Group, id, fence, Ct)).Should().BeTrue();

        reader.Observe().Where(m => m.Name == KeyMoveTelemetry.KeysTotalInstrument).Select(m => (m.Tags["cache"], m.Value)).Should().Equal((kit.Kit.Cid, 2d));
    }

    [Fact]
    public async Task The_leaders_start_dry_run_counts_the_duplicates_it_will_copy_in_the_total()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        using var reader = new ProgressReader("group", kit.Kit.Group);
        await kit.SeedAsync("k0", "k1");
        await kit.Db.StringSetAsync(kit.Kit.L("k2"), "vv");
        await kit.Db.StringSetAsync(kit.Kit.N("k2"), "old");
        var store = new StateStore(kit.Db, kit.Kit.Names, kit.Kit.Scripts, null!, kit.Kit.Clock);
        var caches = StateRecord.EncodeCaches([kit.Kit.Cid]);
        (await kit.Kit.Scripts.InitAsync(kit.Kit.Names.State(kit.Kit.Group), caches, StateRecord.HashOfCaches(caches), 0, 1)).Code.Should().Be(MoveScripts.StateCreated);
        var id = (await store.ReadAsync(kit.Kit.Group, Ct))!.Id;
        var fence = new LeaseFence(kit.Kit.Names.Lead(kit.Kit.Group), "leader");
        await kit.Db.StringSetAsync(fence.Key, fence.Token);
        var setup = new KeyMoveSetup([], null!, null!, kit.Space, null, string.Empty);
        var service = new DryRunService(setup, null!, (_, _) => Runner(kit), kit.Kit.Clock);

        (await service.RunBeforeStartAsync(store, kit.Kit.Group, id, fence, Ct)).Should().BeTrue();

        reader.Observe().Where(m => m.Name == KeyMoveTelemetry.KeysTotalInstrument).Select(m => (m.Tags["cache"], m.Value)).Should().Equal((kit.Kit.Cid, 3d));
    }

    private static RedisResult Page(string cursor, params string[] keys) =>
        RedisResult.Create([RedisResult.Create((RedisValue)cursor), RedisResult.Create(keys.Select(key => (RedisValue)key).ToArray())]);

    private static KeyMoveCache CacheOf(MoverKit kit)
    {
        var inPlace = kit.Kit.L(string.Empty);
        var standard = kit.Kit.N(string.Empty);
        return new KeyMoveCache(
            kit.Kit.Cid,
            kit.Kit.Group,
            false,
            false,
            false,
            null,
            inPlace + "*",
            kit.Kit.L,
            key => key.StartsWith(inPlace, StringComparison.Ordinal) ? key[inPlace.Length..] : null,
            standard + "*",
            kit.Kit.N,
            key => key.StartsWith(standard, StringComparison.Ordinal) ? key[standard.Length..] : null);
    }

    private static Dictionary<string, long> Counts(DryRunReport report, string cacheId) => report.Caches[cacheId].Counts.ToDictionary(c => c.Key, c => c.Value);

    private static async Task SeedEveryClassAsync(MoverKit kit)
    {
        await kit.SeedAsync(new Dictionary<string, (string, TimeSpan?)>
        {
            ["ok"] = ("v", null),
            ["ok2"] = ("v2", Hour),
            ["short"] = ("v", TimeSpan.FromMinutes(1)),
            ["big:1"] = ("big:1", null),
            ["exp:1"] = ("exp:1", null),
            ["junk:1"] = ("junk:1", null),
            ["weird:1"] = ("v", null),
            ["dup"] = ("v", null),
            ["null:1"] = ("null:1", null),
        });
        await kit.Db.StringSetAsync(kit.Kit.N("dup"), "n-value");
    }

    // Every key of the test's namespace with its dump and whether it expires.
    private static async Task<Dictionary<string, (string Dump, bool Expires)>> DumpAsync(MoverKit kit)
    {
        var dump = new Dictionary<string, (string, bool)>(StringComparer.Ordinal);
        foreach (var key in kit.Kit.Mux.GetServers()[0].Keys(pattern: $"*{kit.Kit.Unique}*"))
        {
            var bytes = await kit.Db.KeyDumpAsync(key);
            dump[key.ToString()] = (Convert.ToBase64String(bytes ?? []), await kit.Db.KeyTimeToLiveAsync(key) is not null);
        }

        return dump;
    }

    // Advances every timer the run waits on, and ends the pause of the rate as soon as the run waits on one.
    private static async Task DriveAsync(MoverKit kit, PausedMoveRate rate, Task run)
    {
        kit.Kit.Time.Advance(MoverKit.Quick.MoverPollInterval);
        while (!run.IsCompleted)
        {
            var next = kit.Kit.Time.NextTimerAsync(_ => true, Ct);
            if (await Task.WhenAny(run, next) == run)
            {
                break;
            }

            rate.Pause = null;
            kit.Kit.Time.Advance(await next);
        }
    }

    private static async Task DryRunAsync(MoverKit kit, IMoveRate rate)
    {
        var run = Runner(kit, rate: rate).RunAsync(Ct);
        await kit.Kit.Time.AdvanceNextTimerWhileRunningAsync(run, Ct);
        await run;
    }

    private static DryRunner Runner(MoverKit kit, IMoveRate? rate = null, DryRunOptions? options = null, KeyMoveMoverOptions? rates = null, IScanUnits? units = null, MoverOptions? moverOptions = null, IGroupKeySpace? space = null, IReadOnlyDictionary<string, IMoveTarget>? targets = null, Action<KeyMoveAlert>? alert = null, bool distinctKeys = false, MoveSide side = MoveSide.InPlace) =>
        new(
            kit.Kit.Group,
            kit.Kit.Plane,
            space ?? kit.Space,
            targets ?? new Dictionary<string, IMoveTarget> { [kit.Target.CacheId] = kit.Target },
            units ?? kit.Units,
            string.Empty,
            rate ?? NoLimit.Instance,
            kit.Kit.Clock,
            moverOptions ?? MoverKit.Quick,
            options,
            rates,
            side,
            alert: alert,
            distinctKeys: distinctKeys);

    // Pauses for the first calls and charges a wait for every key, and keeps the bytes it was asked to reserve.
    private sealed class SlowRate(int pauses, TimeSpan wait) : IMoveRate
    {
        private int _pauseCalls;

        public int PauseCalls => _pauseCalls;

        public List<long> Reserved { get; } = [];

        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>(Interlocked.Increment(ref _pauseCalls) <= pauses ? "red" : null);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public string? PauseDetail(string unit) => null;

        public TimeSpan Reserve(string unit, int keys, long bytes)
        {
            Reserved.Add(bytes);
            return wait;
        }

        public void Owe(string unit, long bytes)
        {
        }

        public long TakeDebt(string unit) => 0;

        public void Observed(string unit, MoveResult result, TimeSpan elapsed)
        {
        }
    }
}
