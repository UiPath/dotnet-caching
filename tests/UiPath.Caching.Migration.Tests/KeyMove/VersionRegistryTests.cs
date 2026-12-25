using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The leader keeps the durable version set of a versioned cache: it stamps the live versions, seeds the previous version once, and prunes a version that aged out with no standard key left.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class VersionRegistryTests(RedisFixture fixture) : IAsyncLifetime
{
    private static readonly TimeSpan Life = TimeSpan.FromHours(1);
    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero));
    private readonly string _unique = Guid.NewGuid().ToString("N")[..10];
    private readonly List<string> _scanned = [];
    private readonly List<KeyMoveAlert> _alerts = [];
    private ConnectionMultiplexer? _mux;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _mux!.GetDatabase();

    private MoveKeyNames Names => new(string.Empty, $"lib{_unique}:", false);

    private RedisKey Anchors => Names.VersionAnchors("g", "c");

    public async ValueTask InitializeAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        _mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
    }

    public async ValueTask DisposeAsync()
    {
        if (_mux is not null)
        {
            await Db.KeyDeleteAsync([Names.Versions("g", "c"), Names.VersionSeed("g", "c"), Names.Versions("g", "d"), Names.VersionSeed("g", "d"), Anchors, Names.VersionAnchors("g", "d")]);
            await _mux.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_leader_records_its_own_and_every_advertised_version_and_seeds_the_previous_one()
    {
        var registry = Registry(Cache());

        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3"), Advert("v:other=v9")], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v1", "v2", "v3");
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v3")).Should().Be(_clock.GetUtcNow().ToUnixTimeMilliseconds());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_leader_waits_for_an_advertised_version_to_have_an_anchor_before_recording_it(bool previous)
    {
        var registry = Registry(Cache() with { PreviousVersion = previous ? "v3" : "v1" });
        var fresh = new[] { Advert("v:c=v3") };

        await registry.RecordAsync(Db, Names, "g", null, fresh, NoKeys, Ct);
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v3")).Should().BeNull();

        await Db.HashSetAsync(Anchors, "v3", "v2");
        _clock.Advance(TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, fresh, NoKeys, Ct);
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v3")).Should().Be(_clock.GetUtcNow().ToUnixTimeMilliseconds());
    }

    [Fact]
    public async Task A_durable_legacy_member_gets_a_default_anchor_and_keeps_its_keys()
    {
        var registry = Registry(Cache() with { InPlacePatternOf = v => $"l:{v}:*" });
        var set = Names.Versions("g", "c");
        await Db.SortedSetAddAsync(set, "v1", _clock.GetUtcNow().ToUnixTimeMilliseconds());
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        var held = new List<string>();

        Task<bool> HeldInPlace(string pattern, CancellationToken _)
        {
            held.Add(pattern);
            return Task.FromResult(pattern == "l:v1:*");
        }

        await registry.RecordAsync(Db, Names, "g", null, [], HeldInPlace, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        (await Db.HashGetAsync(Anchors, "v1")).Should().Be((RedisValue)"v1");
        registry.Of("c").Should().Equal("v1", "v2");
        held.Should().Contain(["n:v1:*", "l:v1:*"]);

        _clock.Advance(Life / 4);
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2");
        (await Db.HashExistsAsync(Anchors, "v1")).Should().BeFalse();
    }

    [Fact]
    public async Task A_standard_key_can_serve_several_versions_when_compatible_ones_are_registered_when_live_ones_share_it_and_until_the_set_is_read()
    {
        var registry = Registry(Cache());
        registry.CanShareStandardKeys("c").Should().BeTrue("nothing was read yet");
        registry.CanShareStandardKeys("other").Should().BeFalse("a cache without versions has one key per entry");

        await registry.StampAsync(Db, Names, "g", Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.CanShareStandardKeys("c").Should().BeFalse();

        await Db.HashSetAsync(Anchors, "v3", "v2");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.CanShareStandardKeys("c").Should().BeTrue("a newer version uses the key of this one");

        var newer = Registry(Cache() with { Version = "v4", CompatibleWith = ["v2"] });
        await newer.ReadAsync(Db, Names, "g", Ct);
        newer.CanShareStandardKeys("c").Should().BeTrue();
    }

    [Fact]
    public async Task Only_a_duplicate_anchor_among_live_versions_needs_shared_delete_tracking()
    {
        var registry = Registry(Cache());
        await registry.StampAsync(Db, Names, "g", Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeFalse();

        await Db.HashSetAsync(Anchors, "v3", "v1");
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeFalse("v3 has an anchor but is not in the live set");

        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeTrue("the two other versions share an anchor");

        await Db.HashSetAsync(Anchors, "v3", "v3");
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeFalse();

        await Db.HashSetAsync(Anchors, "v3", "v2");
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeTrue("v3 now shares the own version's anchor");

        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.SharesStandardKeys("c").Should().BeFalse();
    }

    [Fact]
    public async Task A_stale_own_version_cannot_open_serving_until_the_node_stamps_and_reads_it_back()
    {
        var key = Names.Versions("g", "c");
        await Db.HashSetAsync(Anchors, "v2", "v2");
        await Db.SortedSetAddAsync(key, "v2", _clock.GetUtcNow().ToUnixTimeMilliseconds());
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        var registry = Registry(Cache());
        var stamp = registry.StampOf("c")!;
        var refusing = InterceptStamp(Db, () =>
            Task.FromException<bool>(new RedisServerException(RedisErrorKind.Unknown, CommandFlags.DemandMaster, "Stamp failed.")));

        await registry.StampAsync(refusing, Names, "g", Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        registry.Of("c").Should().Contain("v2");
        stamp.Ready.Should().BeFalse();

        await registry.RetryStampAsync(Db, Names, "g", Ct);
        (await Db.SortedSetScoreAsync(key, "v2")).Should().Be(_clock.GetUtcNow().ToUnixTimeMilliseconds());
        stamp.Ready.Should().BeFalse();
        await registry.ReadAsync(Db, Names, "g", Ct);
        stamp.Ready.Should().BeTrue();
    }

    [Fact]
    public async Task A_failed_anchor_stamp_alerts_and_does_not_stamp_the_version()
    {
        var registry = new VersionRegistry([Cache(), Cache() with { Name = "d" }], _clock, _alerts.Add);
        await Db.StringSetAsync(Anchors, "wrong type");

        await registry.StampAsync(Db, Names, "g", Ct);

        _alerts.Should().ContainSingle(a => a.Code == "versions_failed" && a.Scope == "c");
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v2")).Should().BeNull();
        (await Db.SortedSetScoreAsync(Names.Versions("g", "d"), "v2")).Should().NotBeNull();
    }

    [Fact]
    public async Task A_version_that_aged_out_with_no_standard_key_is_pruned_and_the_previous_one_is_not_seeded_again()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);

        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2");
        _scanned.Should().Contain(["n:v1:*", "n:v3:*"]);
        (await Db.HashGetAllAsync(Anchors)).Should().Equal(new HashEntry("v2", "v2"));
    }

    [Fact]
    public async Task An_aged_version_that_a_standard_key_still_holds_stays()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);

        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], (pattern, _) => Task.FromResult(pattern == "n:v3:*"), Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2", "v3");
    }

    [Fact]
    public async Task A_version_inside_its_life_or_still_advertised_stays_and_a_cache_with_no_known_life_prunes_nothing()
    {
        var bounded = Registry(Cache());
        await StampAdvertisedAsync("v3", "v4");
        await bounded.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3"), Advert("v:c=v4")], NoKeys, Ct);
        _clock.Advance(Life - TimeSpan.FromSeconds(1));
        await bounded.RecordAsync(Db, Names, "g", null, [Advert("v:c=v4")], NoKeys, Ct);
        _clock.Advance(TimeSpan.FromSeconds(2));
        await bounded.RecordAsync(Db, Names, "g", null, [Advert("v:c=v4")], NoKeys, Ct);
        await bounded.ReadAsync(Db, Names, "g", Ct);
        bounded.Of("c").Should().Equal("v2", "v4");

        var unbounded = Registry(Cache() with { MaxSourceTtl = null });
        _clock.Advance(TimeSpan.FromDays(30));
        await unbounded.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await unbounded.ReadAsync(Db, Names, "g", Ct);
        unbounded.Of("c").Should().Equal("v2", "v4");
    }

    [Fact]
    public async Task A_cache_whose_standard_keys_carry_no_version_never_prunes_a_version()
    {
        var registry = Registry(Cache() with { StandardPatternOf = null });
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);

        _clock.Advance(Life * 3);
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v1", "v2", "v3");
    }

    [Fact]
    public async Task An_aged_version_that_keeps_its_standard_keys_is_scanned_again_only_after_a_quarter_of_its_life()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        var scans = 0;
        Task<bool> Held(string pattern, CancellationToken token)
        {
            scans += pattern == "n:v3:*" ? 1 : 0;
            return Task.FromResult(pattern == "n:v3:*");
        }

        await registry.RecordAsync(Db, Names, "g", null, [], Held, Ct);
        _clock.Advance(Life / 4 - TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], Held, Ct);
        scans.Should().Be(1);

        _clock.Advance(TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], Held, Ct);
        scans.Should().Be(2);
    }

    [Fact]
    public async Task A_scan_that_failed_is_due_again_on_the_next_step()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], (pattern, _) => pattern == "n:v3:*" ? throw new InvalidOperationException("scan failed") : Task.FromResult(true), Ct);
        _alerts.Should().ContainSingle(a => a.Code == "versions_failed").Which.Detail.Should().Contain("scan failed");
        var scans = 0;

        await registry.RecordAsync(
            Db,
            Names,
            "g",
            null,
            [],
            (pattern, _) =>
            {
                scans += pattern == "n:v3:*" ? 1 : 0;
                return Task.FromResult(true);
            },
            Ct);

        scans.Should().Be(1);
    }

    [Fact]
    public async Task A_cache_whose_record_fails_is_reported_and_the_next_cache_of_the_group_is_still_recorded()
    {
        var registry = new VersionRegistry([Cache(), Cache() with { Name = "d" }], _clock, _alerts.Add);
        await Db.StringSetAsync(Names.Versions("g", "c"), "not a set");

        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);

        (await Db.SortedSetScoreAsync(Names.Versions("g", "d"), "v2")).Should().NotBeNull();
        _alerts.Should().ContainSingle().Which.Should().Match<KeyMoveAlert>(a => a.Code == "versions_failed" && a.Scope == "c");
        (await Db.HashExistsAsync(Anchors, "v2")).Should().BeFalse("the wrong-type version key aborts both writes");
    }

    [Fact]
    public async Task A_prune_candidate_whose_scan_fails_is_reported_and_the_next_candidate_is_still_pruned()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3", "v4");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3"), Advert("v:c=v4")], NoKeys, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));

        await registry.RecordAsync(Db, Names, "g", null, [], (pattern, _) => pattern == "n:v3:*" ? throw new InvalidOperationException("scan failed") : Task.FromResult(false), Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2", "v3");
        _alerts.Should().ContainSingle().Which.Code.Should().Be("versions_failed");
    }

    [Fact]
    public async Task An_aged_version_whose_router_keys_remain_in_place_stays()
    {
        var registry = Registry(Cache() with { InPlacePatternOf = v => $"l:{v}:*" });
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));

        await registry.RecordAsync(Db, Names, "g", null, [], (pattern, _) => Task.FromResult(pattern == "l:v3:*"), Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2", "v3");
    }

    [Fact]
    public async Task A_stamp_or_a_read_that_redis_does_not_answer_ends_with_the_start_token()
    {
        var registry = Registry(Cache());
        var stampDatabase = InterceptStamp(Db, () => new TaskCompletionSource<bool>().Task);
        var silent = InterceptingProxy.Wrap<IDatabase>(Db, (method, _) => method.Name switch
        {
            nameof(IDatabase.SortedSetRangeByRankAsync) => new TaskCompletionSource<RedisValue[]>().Task,
            _ => InterceptingProxy.Proceed,
        });
        using var stampStop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        using var readStop = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var stamp = registry.StampAsync(stampDatabase, Names, "g", stampStop.Token);
        var read = registry.ReadAsync(silent, Names, "g", readStop.Token);
        stamp.IsCompleted.Should().BeFalse();
        read.IsCompleted.Should().BeFalse();
        await stampStop.CancelAsync();
        await readStop.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stamp);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
    }

    [Fact]
    public async Task An_advertised_version_that_breaks_the_part_rules_is_skipped_and_reported_and_one_of_another_scope_is_skipped()
    {
        var registry = Registry(Cache());

        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", "s1", [new NodeAdvert("a", TimeSpan.Zero, ["v:c=bad version", "sc=s1"]), new NodeAdvert("b", TimeSpan.Zero, ["v:c=v7", "sc=s2"]), new NodeAdvert("c", TimeSpan.Zero, ["v:c=v3", "sc=s1"])], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v1", "v2", "v3");
        _alerts.Should().ContainSingle().Which.Code.Should().Be("invalid_version");
    }

    [Fact]
    public async Task A_member_that_breaks_the_part_rules_is_skipped_on_read_and_reported()
    {
        var registry = Registry(Cache());
        await registry.StampAsync(Db, Names, "g", Ct);
        await Db.SortedSetAddAsync(Names.Versions("g", "c"), "bad version", _clock.GetUtcNow().ToUnixTimeMilliseconds());

        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v1", "v2");
        _alerts.Should().ContainSingle().Which.Code.Should().Be("invalid_version");
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        _scanned.Should().NotContain("n:bad version:*");
    }

    [Fact]
    public async Task A_version_stamped_while_the_leader_checked_it_is_not_pruned()
    {
        var registry = Registry(Cache());
        await StampAdvertisedAsync("v3");
        await registry.RecordAsync(Db, Names, "g", null, [Advert("v:c=v3")], NoKeys, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));

        // A node of v3 starts and stamps its version between the leader's read of the aged versions and its removal.
        async Task<bool> StampedMeanwhile(string pattern, CancellationToken token)
        {
            if (pattern == "n:v3:*")
            {
                await Db.SortedSetAddAsync(Names.Versions("g", "c"), "v3", _clock.GetUtcNow().ToUnixTimeMilliseconds());
            }

            return false;
        }

        await registry.RecordAsync(Db, Names, "g", null, [], StampedMeanwhile, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2", "v3");
        (await Db.HashGetAsync(Anchors, "v3")).Should().Be((RedisValue)"v3");
    }

    [Fact]
    public async Task A_prune_checking_an_aged_compat_member_cannot_remove_its_restarted_stamp()
    {
        var leader = Registry(Cache() with { PreviousVersion = null, InPlacePatternOf = v => $"l:{v}:*" });
        var compat = Cache() with { Version = "v3", PreviousVersion = null, CompatibleWith = ["v2"] };
        await leader.StampAsync(Db, Names, "g", Ct);
        await leader.ReadAsync(Db, Names, "g", Ct);
        await Registry(compat).StampAsync(Db, Names, "g", Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));

        var scanning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePrune = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<bool> NoKeysAfterStampAsync(string pattern, CancellationToken token)
        {
            if (pattern == "l:v3:*")
            {
                scanning.SetResult();
                await releasePrune.Task.WaitAsync(token);
            }

            return false;
        }

        var pruning = leader.RecordAsync(Db, Names, "g", null, [], NoKeysAfterStampAsync, Ct);
        var restarted = Registry(compat);
        try
        {
            var checkpoint = await Task.WhenAny(scanning.Task, pruning).WaitAsync(Ct);
            checkpoint.Should().BeSameAs(scanning.Task);
            var observed = InterceptingProxy.Wrap<IDatabase>(Db, (method, args) =>
                method.Name == nameof(IDatabase.CreateTransaction)
                    ? ObserveStamp(Db.CreateTransaction(args[0]))
                    : InterceptingProxy.Proceed);
            await restarted.StampAsync(observed, Names, "g", Ct);
            releasePrune.Task.IsCompleted.Should().BeTrue("the leader tried to prune immediately after the transaction");
        }
        finally
        {
            releasePrune.TrySetResult();
            await pruning;
        }

        // The next leader step would repair a member left with no anchor to its own version.
        await leader.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await restarted.ReadAsync(Db, Names, "g", Ct);

        (await Db.HashGetAsync(Anchors, "v3")).Should().Be((RedisValue)"v2");
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v3")).Should().Be(_clock.GetUtcNow().ToUnixTimeMilliseconds());
        restarted.StampOf("c")!.Ready.Should().BeTrue();

        ITransaction ObserveStamp(ITransaction transaction) =>
            InterceptingProxy.Wrap(transaction, (method, args) => method.Name == nameof(ITransaction.ExecuteAsync)
                ? PruneAfterStampAsync(transaction, (CommandFlags)args[0]!)
                : InterceptingProxy.Proceed);

        async Task<bool> PruneAfterStampAsync(ITransaction transaction, CommandFlags flags)
        {
            var stamped = await transaction.ExecuteAsync(flags);
            releasePrune.SetResult();
            await pruning;
            return stamped;
        }
    }

    [Fact]
    public async Task A_starting_node_stamps_its_own_version_before_any_leader_runs()
    {
        var registry = Registry(Cache());

        await registry.StampAsync(Db, Names, "g", Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v1", "v2");
        (await Db.SortedSetScoreAsync(Names.Versions("g", "c"), "v2")).Should().Be(_clock.GetUtcNow().ToUnixTimeMilliseconds());
    }

    [Fact]
    public async Task A_node_reads_the_anchors_after_the_version_set()
    {
        var registry = Registry(Cache() with { PreviousVersion = null });
        await registry.StampAsync(Db, Names, "g", Ct);
        var calls = new List<string>();
        var observed = InterceptingProxy.Wrap<IDatabase>(Db, (method, _) =>
        {
            calls.Add(method.Name);
            return InterceptingProxy.Proceed;
        });

        await registry.ReadAsync(observed, Names, "g", Ct);

        calls.Should().Equal(nameof(IDatabase.SortedSetRangeByRankAsync), nameof(IDatabase.HashGetAllAsync));
        (await Db.HashGetAsync(Anchors, "v2")).Should().Be((RedisValue)"v2");
    }

    [Fact]
    public async Task A_previous_version_the_leader_pruned_is_not_seeded_again_by_a_starting_node()
    {
        var registry = Registry(Cache());
        await registry.StampAsync(Db, Names, "g", Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);

        await Registry(Cache()).StampAsync(Db, Names, "g", Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2");
    }

    [Fact]
    public async Task A_version_that_shares_the_own_standard_keys_is_pruned_once_aged_by_its_router_keys_alone()
    {
        var registry = Registry(Cache() with { StandardPatternOf = v => v is "v1" or "v2" ? "n:v1:*" : $"n:{v}:*", InPlacePatternOf = v => $"l:{v}:*" });
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);

        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        await registry.RecordAsync(Db, Names, "g", null, [], SharedKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().Equal("v2");
        _scanned.Should().Contain("l:v1:*").And.NotContain("n:v1:*", "the shared standard keys stay while the own version lives");
    }

    [Fact]
    public async Task A_read_that_finds_the_same_members_returns_the_same_list()
    {
        var registry = Registry(Cache());
        registry.Of("c").Should().BeNull("nothing was read yet");
        await registry.RecordAsync(Db, Names, "g", null, [], NoKeys, Ct);
        await registry.ReadAsync(Db, Names, "g", Ct);
        var first = registry.Of("c");

        await registry.ReadAsync(Db, Names, "g", Ct);

        registry.Of("c").Should().BeSameAs(first);
    }

    [Fact]
    public void An_unversioned_cache_is_neither_advertised_nor_recorded()
    {
        var registry = Registry(Cache() with { Version = null });

        registry.Any.Should().BeFalse();
        registry.Own.Should().BeEmpty();
    }

    private static NodeAdvert Advert(string token) => new("n", TimeSpan.Zero, [token]);

    private static KeyMoveCache Cache() => new("c", "g", false, false, false, Life, "l:*", k => k, k => k, "n:*", k => k, k => k)
    {
        Version = "v2",
        PreviousVersion = "v1",
        StandardPatternOf = v => $"n:{v}:*",
    };

    private static IDatabase InterceptStamp(IDatabase database, Func<Task<bool>> execute) =>
        InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name != nameof(IDatabase.CreateTransaction))
            {
                return InterceptingProxy.Proceed;
            }

            return InterceptingProxy.Wrap(database.CreateTransaction(args[0]), (queued, _) =>
                queued.Name == nameof(ITransaction.ExecuteAsync) ? execute() : InterceptingProxy.Proceed);
        });

    private VersionRegistry Registry(KeyMoveCache cache) => new([cache], _clock, _alerts.Add);

    private Task StampAdvertisedAsync(params string[] versions) =>
        Db.HashSetAsync(Anchors, [.. versions.Select(version => new HashEntry(version, version))]);

    // Only the standard keys the own version shares are present.
    private Task<bool> SharedKeys(string pattern, CancellationToken token)
    {
        _scanned.Add(pattern);
        return Task.FromResult(pattern == "n:v1:*");
    }

    private Task<bool> NoKeys(string pattern, CancellationToken token)
    {
        _scanned.Add(pattern);
        return Task.FromResult(false);
    }
}
