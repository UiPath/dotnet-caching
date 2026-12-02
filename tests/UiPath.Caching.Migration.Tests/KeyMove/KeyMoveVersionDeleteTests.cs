using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The client of another version runs the delete row of the state in force over that version's L and N, with its own fences.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveVersionDeleteTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Forward_the_other_version_deletes_its_L_and_N_and_replaces_its_own_fence(bool scripts)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await SeedAsync(kit);
        using var other = Other(kit, out _);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.ExistsAsync(L1(kit))).Should().BeFalse();
        (await kit.ExistsAsync(N1(kit))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.Names.ForwardFence(N1(kit)))).Should().BeTrue();
        (await kit.GetAsync(kit.L("k"))).Should().Be("own");
        (await kit.GetAsync(kit.N("k"))).Should().Be("own");
    }

    [Fact]
    public async Task In_reverse_the_other_version_deletes_its_N_and_replaces_the_reverse_fence_of_its_L()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await SeedAsync(kit);
        using var other = Other(kit, out _);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.ExistsAsync(N1(kit))).Should().BeFalse();
        (await kit.ExistsAsync(L1(kit))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.Names.ReverseFence(L1(kit)))).Should().BeTrue();
        (await kit.GetAsync(kit.N("k"))).Should().Be("own");
    }

    [Fact]
    public async Task Outside_a_move_the_other_version_deletes_through_its_plain_client()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        using var other = Other(kit, out var plain);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        plain.Removes.Should().Be(1);
        kit.Plain.Removes.Should().Be(0);
    }

    [Theory]
    [InlineData(false, true, "fwd", false, false, false)]
    [InlineData(true, true, "fwd", false, false, false)]
    [InlineData(false, false, "fwd", false, false, false)]
    [InlineData(true, false, "fwd", false, false, false)]
    [InlineData(false, false, "rev", false, false, false)]
    [InlineData(false, true, "fwd", true, false, false)]
    [InlineData(false, true, "fwd", false, true, false)]
    [InlineData(true, false, "fwd", false, true, false)]
    [InlineData(false, true, "fwd", false, true, true)]
    [InlineData(true, false, "fwd", false, true, true)]
    public async Task A_union_delete_keeps_each_moving_version_fenced_and_deduplicates_plain_deletes_in_done(bool batch, bool sharedWithOwn, string direction, bool noOrigin, bool done, bool swept)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin, clock: clock);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(done ? "S5" : "S3", swept: swept, direction: direction);
        var shared = sharedWithOwn ? kit.N("k") : kit.N("members");
        await kit.PrepareAsync("members");
        await kit.Db.StringSetAsync(kit.N("k"), "shared");
        await kit.Db.StringSetAsync(shared, "member");
        var control = kit.Names.ControlFor(kit.Group, shared);
        string[] sources = swept ? [] : [kit.L("k"), L1(kit), kit.L("k") + ":v3"];
        foreach (var key in sources)
        {
            await kit.Db.StringSetAsync(key, "old");
            if (noOrigin)
            {
                await kit.Db.HashSetAsync(control, kit.Names.MarkerField(key), kit.Id + "|old");
            }
        }

        KeyMoveClient<Item> OtherVersion(string version) =>
            KeyMoveClient<Item>.ForVersion(kit.Client.Parts, version, (key, v) => $"{kit.L(key)}:{v}", (_, _) => shared, kit.Plain);

        await using var node = TestNode.Create(new FakeBus(), clock, [], kit.Cid, group: kit.Group, library: kit.Client, version: () => "v2", versionClient: OtherVersion);
        node.Cache.Versions!.Attach(() => ["v1", "v2", "v3"], () => true);
        ICache<Item> cache = node.Cache;

        var removed = batch ? await cache.RemoveAsync([new CacheKey("k")], Ct) : await cache.RemoveAsync(new CacheKey("k"), Ct);

        removed.Should().BeTrue();
        var standardStep = done ? SchedulePointStep.StandardWrite : direction == "rev" ? SchedulePointStep.SourceDelete : SchedulePointStep.Bump;
        var expected = done ? (sharedWithOwn ? 1 : 2) : 3;
        kit.Schedule.Steps.Count(step => step == standardStep).Should().Be(expected);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(shared)).Should().BeFalse();
        foreach (var key in sources)
        {
            (await kit.ExistsAsync(key)).Should().BeFalse();
            (await kit.Db.HashExistsAsync(control, kit.Names.MarkerField(key))).Should().BeFalse();
        }
    }

    [Fact]
    public async Task A_swept_done_hash_delete_commits_when_another_version_already_deleted_the_shared_key()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, clock: clock);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["f"] = "old" });
        using var member = new KeyMoveHashClient<Item>(kit.Client.Parts.ForVersion("v1", (key, version) => $"{kit.L(key)}:{version}", null, kit.Plain));
        var standards = new StandardDeleteSet();

        (await kit.Client.RemoveSharedAsync("k", standards, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await member.RemoveSharedAsync("k", standards, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.StandardWrite);
        (await kit.Db.KeyExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_member_delete_invalidates_a_mover_that_captured_the_shared_fence_after_the_own_delete()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.N("k"), "own");
        await kit.Db.StringSetAsync(L1(kit), "old");

        var memberEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseMember = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var memberSchedule = new RecordingSchedule
        {
            Hook = (step, _) => step == SchedulePointStep.SourceDelete ? Pause(memberEntered, releaseMember) : Task.CompletedTask,
        };
        KeyMoveClient<Item> OtherVersion(string version) =>
            KeyMoveClient<Item>.ForVersion(kit.Client.Parts with { Schedule = memberSchedule }, version, (key, v) => $"{kit.L(key)}:{v}", (key, _) => kit.N(key), kit.Plain);

        await using var node = TestNode.Create(new FakeBus(), clock, [], kit.Cid, group: kit.Group, library: kit.Client, version: () => "v2", versionClient: OtherVersion);
        node.Cache.Versions!.Attach(() => ["v1", "v2"], () => true);
        using var member = OtherVersion("v1");
        var moverEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseMover = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var moverSchedule = new RecordingSchedule
        {
            Hook = (step, _) => step == SchedulePointStep.Publish ? Pause(moverEntered, releaseMover) : Task.CompletedTask,
        };
        var mover = new KeyMover<Item>(member.Parts with
        {
            Schedule = moverSchedule,
            Options = member.Parts.Options with { MaxFenceRetries = 0 },
        });
        var removing = ((ICache<Item>)node.Cache).RemoveAsync(new CacheKey("k"), Ct).AsTask();

        try
        {
            (await Task.WhenAny(memberEntered.Task, removing).WaitAsync(Ct)).Should().BeSameAs(memberEntered.Task);
            var fence = kit.Names.ForwardFence(kit.N("k"));
            var ownFence = await kit.Db.StringGetAsync(fence);
            ownFence.IsNull.Should().BeFalse();
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
            (await kit.GetAsync(L1(kit))).Should().Be("old");

            var moving = mover.MoveAsync("k", TimeSpan.Zero, kit.Id, AlwaysOwned.Instance, null, Ct).AsTask();
            (await Task.WhenAny(moverEntered.Task, moving).WaitAsync(Ct)).Should().BeSameAs(moverEntered.Task);
            moverSchedule.Steps.Should().ContainInOrder(SchedulePointStep.Capture, SchedulePointStep.ReadSource, SchedulePointStep.Publish);
            (await kit.Db.StringGetAsync(fence)).Should().Be(ownFence);

            releaseMember.SetResult();
            (await removing).Should().BeTrue();
            (await kit.ExistsAsync(L1(kit))).Should().BeFalse();
            releaseMover.SetResult();

            var result = await moving;
            result.Moved.Should().BeFalse();
            result.SkipReason.Should().Be("fence_refused");
            (await kit.Db.StringGetAsync(fence)).Should().NotBe(ownFence);
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }
        finally
        {
            releaseMember.TrySetResult();
            releaseMover.TrySetResult();
        }

        static Task Pause(TaskCompletionSource entered, TaskCompletionSource release)
        {
            entered.TrySetResult();
            return release.Task.WaitAsync(Ct);
        }
    }

    [Fact]
    public async Task A_started_node_has_stamped_and_read_its_own_version_before_it_serves()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);

        host.VersionsAtStart.Should().Equal("v1", "v2");
    }

    [Fact]
    public async Task Flag_off_serves_from_the_source_during_a_failed_startup_stamp_and_after_the_poll()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true, failInitialVersionStamp: true);
        var set = host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId);
        var anchors = host.Names.VersionAnchors(MovingCacheHost.Group, MovingCacheHost.CacheId);
        host.Alerts.Should().Contain(a => a.Code == "versions_failed");
        (await host.Db.SortedSetScoreAsync(set, "v2")).Should().BeNull();

        (await host.Cache.SetAsync(new CacheKey("k"), [1], Ct)).Should().BeTrue();
        (await host.Cache.GetAsync(new CacheKey("k"), Ct)).Should().Equal(1);
        (await host.Db.KeyExistsAsync(host.InPlace("k"))).Should().BeTrue();

        await host.Db.KeyDeleteAsync(anchors);
        await host.StepVersionsAsync();
        host.DurableVersions.Should().Contain("v2");
        (await host.Cache.GetAsync(new CacheKey("k"), Ct)).Should().Equal(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_pending_stamp_preserves_bypass_and_library_fallback_then_enables_the_library(bool bypass)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var registration = new KeyMoveCache(kit.Cid, kit.Group, false, false, false, null, kit.L("*"), kit.L, _ => null, kit.N("*"), kit.N, _ => null) { Version = "v2" };
        var registry = new VersionRegistry([registration], clock);
        var core = new RouterCore(clock, TestSettings.Of(_ => true, groups: kit.Group), NullLogger.Instance) { KeyMoveVersions = registry, SourceDatabase = _ => ValueTask.FromResult(kit.Db) };
        var member = new FakeBackend([], clock);
        await using var node = TestNode.Create(new FakeBus(), clock, [], kit.Cid, group: kit.Group, sharedCore: core, version: () => "v2", localCap: TimeSpan.Zero, previousVersion: "v1", versionClient: _ => member);
        using var source = new FakeHashBackend([], clock);
        using var library = new FakeHashBackend([], clock);
        using var hashMember = new FakeHashBackend([], clock);
        var hashRegistration = new RouterHashCacheRegistration<Item>
        {
            Name = kit.Cid,
            Group = kit.Group,
            Source = source,
            RedisKey = key => TestNode.Versions.Format(key, SegmentVersionFormat.Of("v2")),
            Version = () => "v2",
            PreviousVersion = "v1",
            StandardKeyFormat = TestNode.Versions,
        };
        using var hash = new RoutedHashCache<Item>(core, hashRegistration, library, "v2", _ => hashMember);
        IHashCache<Item> hashCache = hash;
        var hashKey = CacheKey.Verbatim(kit.L("pending-hash"));
        var previousHash = TestNode.Versions.Format(hashKey.Name, SegmentVersionFormat.Of("v1"));

        try
        {
            if (bypass)
            {
                await node.Router.EnterBypassAsync(Ct);
            }

            (await node.Cache.SetAsync("before", new Item("source"), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
            (await node.Cache.TryGetAsync("before", Ct)).Should().Be(new Item("source"));
            await kit.Db.HashSetAsync(previousHash, "f", "previous");
            (await hashCache.SetAsync(hashKey, KeyMoveHashKit.Items(("f", "source")), Ct)).Should().BeTrue();
            (await hashCache.GetItemAsync(hashKey, "f", Ct)).Should().Be(new Item("source"));
            node.SourceBackend.Writes.Should().Be(1);
            node.LibraryBackend.Writes.Should().Be(0);
            node.LibraryBackend.Reads.Should().Be(0);
            source.Writes.Should().Be(1);
            library.Writes.Should().Be(0);
            library.Reads.Should().Be(0);

            (await node.Cache.RemoveAsync("before", Ct)).Should().Be(WriteOutcome.Committed);
            (await hashCache.RemoveAsync(hashKey, Ct)).Should().BeTrue();
            (await kit.Db.KeyExistsAsync(previousHash)).Should().Be(bypass);
            member.Removes.Should().Be(0);
            hashMember.Removes.Should().Be(0);
            await registry.RetryStampAsync(kit.Db, kit.Names, kit.Group, Ct);
            await registry.ReadAsync(kit.Db, kit.Names, kit.Group, Ct);
            if (bypass)
            {
                await node.Router.LeaveBypassAsync(Ct);
            }

            (await node.Cache.SetAsync("after", new Item("library"), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
            (await hashCache.SetAsync(new CacheKey("after"), KeyMoveHashKit.Items(("f", "library")), Ct)).Should().BeTrue();
            node.LibraryBackend.Writes.Should().Be(1);
            library.Writes.Should().Be(1);
        }
        finally
        {
            core.BeginStop();
            core.CancelBackground();
            await core.DrainAsync();
            core.DisposeResources();
            await kit.Db.KeyDeleteAsync([kit.Names.VersionAnchors(kit.Group, kit.Cid), kit.Names.Versions(kit.Group, kit.Cid), previousHash]);
        }
    }

    [Theory]
    [InlineData(false, false, false, false)]
    [InlineData(false, true, false, false)]
    [InlineData(true, false, false, false)]
    [InlineData(false, false, true, false)]
    [InlineData(false, true, false, true)]
    public async Task A_pending_source_delete_reaches_other_in_place_keys_and_tells_their_peers(bool batch, bool failOnce, bool fallBack, bool cutOverBeforeRetry)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var move = new KeyMoveCache(kit.Cid, kit.Group, false, false, false, null, kit.L("*"), kit.L, _ => null, kit.N("*"), kit.N, _ => null) { Version = "v2" };
        var registry = new VersionRegistry([move], clock);
        var fail = failOnce;
        var core = new RouterCore(clock, TestSettings.Of(_ => fallBack, groups: kit.Group), NullLogger.Instance)
        {
            KeyMoveVersions = registry,
            SourceDatabase = _ => fail ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.DemandMaster, "source unavailable") : ValueTask.FromResult(kit.Db),
        };
        var cutOver = false;
        var cutOverSetting = TestSettings.Of(_ => cutOver, groups: kit.Group);
        if (cutOverBeforeRetry)
        {
            core.Cutovers = new CutoverCoordinator(core, cutOverSetting, new FakeCutoverStore(), null, TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix };
        }

        var bus = new FakeBus();
        var key = kit.L("pending");
        var previous = TestNode.Versions.Format(key, SegmentVersionFormat.Of("v1"));
        var member = new FakeBackend([], clock);
        await using var old = TestNode.Create(bus, clock, new Dictionary<string, Item> { [key] = new("old") }, kit.Cid, group: kit.Group, version: () => "v1");
        await using var node = TestNode.Create(bus, clock, [], kit.Cid, group: kit.Group, sharedCore: core, version: () => "v2", previousVersion: "v1", versionClient: _ => member);
        try
        {
            if (core.Cutovers is { } cutovers)
            {
                cutovers.EvaluateCutovers();
                (await cutovers.RefreshAsync(Ct)).Should().BeTrue();
            }

            await kit.Db.StringSetAsync(previous, "old");
            await kit.Db.StringSetAsync(kit.N("k"), "standard");
            await old.Cache.TryGetAsync(key, Ct);
            old.IsLocal(key).Should().BeTrue();

            ICache<Item> cache = node.Cache;
            var committed = batch
                ? await cache.RemoveAsync([CacheKey.Verbatim(key)], Ct)
                : (await node.Cache.RemoveAsync(key, Ct)) == WriteOutcome.Committed;

            committed.Should().Be(!failOnce);
            old.IsLocal(key).Should().BeFalse("the other version's peers hear even an uncertain delete");
            member.Removes.Should().Be(0);
            if (failOnce)
            {
                var retry = node.Cache.VersionDeleteRetrier("v1");
                retry.Should().NotBeNull();
                retry!.WaitingKeys.Should().Be(1);
                (await kit.Db.KeyExistsAsync(previous)).Should().BeTrue();
                fail = false;
                cutOver = cutOverBeforeRetry;
                TestSettings.Refresh(cutOverSetting);
                core.Cutovers?.EvaluateCutovers();
                clock.Advance(TimeSpan.FromMilliseconds(100));
                await retry.FlushAsync();
            }

            (await kit.Db.KeyExistsAsync(previous)).Should().Be(cutOverBeforeRetry);
            (await kit.Db.StringGetAsync(kit.N("k"))).Should().Be((RedisValue)"standard");
        }
        finally
        {
            core.BeginStop();
            core.CancelBackground();
            await core.DrainAsync();
            core.DisposeResources();
            await kit.Db.KeyDeleteAsync(previous);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_pending_hash_delete_uses_the_source_and_retries_a_failed_field_delete_as_a_whole_hash(bool fieldsOnly, bool failOnce)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var move = new KeyMoveCache(kit.Cid, kit.Group, false, false, false, null, kit.L("*"), kit.L, _ => null, kit.N("*"), kit.N, _ => null) { Version = "v2" };
        var registry = new VersionRegistry([move], clock);
        var fail = failOnce;
        var core = new RouterCore(clock, TestSettings.Of(_ => true, groups: kit.Group), NullLogger.Instance)
        {
            KeyMoveVersions = registry,
            SourceDatabase = _ => fail ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.DemandMaster, "source unavailable") : ValueTask.FromResult(kit.Db),
        };
        var key = CacheKey.Verbatim(kit.L("hash-delete"));
        var previous = TestNode.Versions.Format(key.Name, SegmentVersionFormat.Of("v1"));
        var standard = kit.N(key.Name);
        var own = new Dictionary<string, StoredHash> { [key.Name] = new() { Fields = KeyMoveHashKit.Items(("remove", "own"), ("keep", "own")) } };
        using var source = new FakeHashBackend(own, clock);
        using var library = new FakeHashBackend([], clock);
        using var member = new FakeHashBackend([], clock);
        var registration = new RouterHashCacheRegistration<Item>
        {
            Name = move.Name,
            Group = move.Group,
            Source = source,
            RedisKey = k => TestNode.Versions.Format(k, SegmentVersionFormat.Of("v2")),
            PreviousVersion = "v1",
            StandardKeyFormat = TestNode.Versions,
        };
        using var hash = new RoutedHashCache<Item>(core, registration, library, "v2", _ => member);
        try
        {
            await kit.Db.HashSetAsync(previous, [new("remove", "previous"), new("keep", "previous")]);
            await kit.Db.HashSetAsync(standard, "remove", "standard");

            var removed = fieldsOnly
                ? await ((ISpanKeyHashCache<Item>)hash).RemoveFieldsAsync(key, ["remove"], Ct)
                : await ((IHashCache<Item>)hash).RemoveAsync(key, Ct);

            removed.Should().Be(!failOnce);
            source.FieldRemoves.Should().Be(fieldsOnly ? 1 : 0);
            source.Removes.Should().Be(fieldsOnly ? 0 : 1);
            if (failOnce)
            {
                var retry = hash.VersionDeleteRetrier("v1");
                retry.Should().NotBeNull();
                retry!.WaitingKeys.Should().Be(1);
                (await kit.Db.HashLengthAsync(previous)).Should().Be(2);

                fail = false;
                await retry.FlushAsync();

                retry.WaitingKeys.Should().Be(0);
                (await kit.Db.KeyExistsAsync(previous)).Should().BeFalse("the source retry removes the entire previous hash");
            }
            else
            {
                (await kit.Db.HashExistsAsync(previous, "remove")).Should().BeFalse();
                (await kit.Db.HashExistsAsync(previous, "keep")).Should().Be(fieldsOnly);
                hash.VersionDeleteRetrier("v1").Should().BeNull();
            }

            registry.StampOf(move.Name)!.Ready.Should().BeFalse();
            library.Removes.Should().Be(0);
            library.FieldRemoves.Should().Be(0);
            member.Removes.Should().Be(0);
            member.FieldRemoves.Should().Be(0);
            (await kit.Db.HashGetAsync(standard, "remove")).Should().Be((RedisValue)"standard");
        }
        finally
        {
            core.BeginStop();
            core.CancelBackground();
            await core.DrainAsync();
            core.DisposeResources();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_pending_string_clear_after_cutover_refuses_before_changing_local_or_peer_state(bool cutOverWhileWaiting)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var move = new KeyMoveCache("values", "group", false, false, false, null, "l:*", key => key, _ => null, "n:*", key => key, _ => null) { Version = "v2" };
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance) { KeyMoveVersions = new VersionRegistry([move], clock) };
        var cutOver = false;
        var cutOverSetting = TestSettings.Of(_ => cutOver);
        core.Cutovers = new CutoverCoordinator(core, cutOverSetting, new FakeCutoverStore(), null, TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix };
        var bus = new FakeBus();
        var store = new Dictionary<string, Item> { ["k"] = new("own") };
        await using var node = TestNode.Create(bus, clock, store, move.Name, group: move.Group, sharedCore: core, version: () => "v2");
        core.Cutovers.EvaluateCutovers();
        (await core.Cutovers.RefreshAsync(Ct)).Should().BeTrue();
        var local = new LocalKey(move.Name, "k");
        var mark = core.Tier.Capture(local, node.Cache.Epoch);
        core.Tier.TryFill(local, mark, node.Cache.Epoch, store["k"], clock.GetUtcNow().AddMinutes(1)).Should().BeTrue();
        var epoch = node.Cache.Epoch.Value;
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.SourceBackend.InFlight = _ => held.Task;
        var write = cutOverWhileWaiting ? node.Cache.SetAsync("held", new Item("write"), cancellationToken: Ct).AsTask() : null;
        var waitingClear = cutOverWhileWaiting ? node.Cache.ClearAsync(Ct).AsTask() : null;

        cutOver = true;
        TestSettings.Refresh(cutOverSetting);
        core.Cutovers.EvaluateCutovers();
        held.SetResult();
        if (write is not null)
        {
            await write;
        }

        await Assert.ThrowsAsync<CacheUnavailableException>(() => waitingClear ?? node.Cache.ClearAsync(Ct).AsTask());

        node.Cache.Epoch.Value.Should().Be(epoch);
        node.IsLocal("k").Should().BeTrue();
        bus.Events.Should().NotContain(e => e.Type == KnownEventTypes.TopicInvalidated);
        store.Should().ContainKey("k");
        core.DisposeResources();
    }

    [Fact]
    public async Task A_string_clear_reports_that_it_cleared_only_the_own_version_while_its_stamp_is_pending()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true, failInitialVersionStamp: true);
        await host.AdvanceAsync("S0", "none");
        await host.SeedAsync("k", [1]);
        var previous = host.InPlaceOf("k", "v1");
        await host.Db.StringSetAsync(previous, "previous");

        var error = await Assert.ThrowsAsync<CacheUnavailableException>(host.ClearAsync);

        error.Message.Should().Contain("other versions were not cleared");
        (await host.Db.KeyExistsAsync(host.InPlace("k"))).Should().BeFalse();
        (await host.Db.StringGetAsync(previous)).ToString().Should().Be("previous");
    }

    [Fact]
    public async Task A_hash_clear_reports_that_it_cleared_only_the_own_version_while_its_stamp_is_pending()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var move = new KeyMoveCache("values", "group", false, false, false, null, "l:*", key => key, _ => null, "n:*", key => key, _ => null) { Version = "v2" };
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance) { KeyMoveVersions = new VersionRegistry([move], clock) };
        var own = new Dictionary<string, StoredHash> { ["k"] = new() { Fields = KeyMoveHashKit.Items(("f", "own")) } };
        using var source = new FakeHashBackend(own, clock);
        using var library = new FakeHashBackend([], clock);
        var sweep = new RecordingSweep();
        var registration = new RouterHashCacheRegistration<Item>
        {
            Name = move.Name,
            Group = move.Group,
            Source = source,
            RedisKey = key => TestNode.Versions.Format(key, SegmentVersionFormat.Of("v2")),
            StandardKeyFormat = TestNode.Versions,
        };
        using var hash = new RoutedHashCache<Item>(core, registration, library, "v2", sweep: sweep);
        hash.Versions!.Attach(() => ["v1"]);

        try
        {
            var error = await Assert.ThrowsAsync<CacheUnavailableException>(() => hash.ClearAsync(Ct).AsTask());

            error.Message.Should().Contain("other versions were not cleared");
            own.Should().BeEmpty();
            source.Clears.Should().Be(1);
            sweep.Calls.Should().BeEmpty();
        }
        finally
        {
            core.DisposeResources();
        }
    }

    [Fact]
    public async Task A_routed_delete_reaches_the_previous_version_and_every_version_the_node_read_from_the_durable_set()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);
        var versions = host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId);
        await host.Db.SortedSetAddAsync(versions, "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());

        await host.StepVersionsAsync();

        host.DurableVersions.Should().Equal("v1", "v2", "v3");
        host.UnionOthers.Should().Equal("v1", "v3");
        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            await host.Db.StringSetAsync(host.InPlaceOf("k", version), "x");
        }

        (await host.Cache.RemoveAsync(new CacheKey("k"), Ct)).Should().BeTrue();

        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            (await host.Db.KeyExistsAsync(host.InPlaceOf("k", version))).Should().BeFalse(version);
        }
    }

    [Fact]
    public async Task A_leader_record_that_fails_still_lets_the_node_read_the_durable_set()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);

        // Starting the host moves the clock past the version loop's first poll; its step must end before this test's, or the two raise the same alert at once and the throttle keeps one.
        await host.VersionLoopIdleAsync();
        var versions = host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId);
        var seed = host.Names.VersionSeed(MovingCacheHost.Group, MovingCacheHost.CacheId);
        await host.Db.SortedSetAddAsync(versions, "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());

        // A seed marker of the wrong type makes the leader's record fail.
        await host.Db.KeyDeleteAsync(seed);
        await host.Db.HashSetAsync(seed, "f", "x");

        await host.StepVersionsAsync();

        host.DurableVersions.Should().Equal("v1", "v2", "v3");
        host.Alerts.Should().Contain(a => a.Code == "versions_failed");
    }

    [Fact]
    public async Task A_router_clear_in_a_key_move_group_removes_every_live_version_and_leaves_dead_versions_and_other_caches()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);
        await host.Db.SortedSetAddAsync(host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId), "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());
        await host.StepVersionsAsync();
        host.UnionOthers.Should().Equal("v1", "v3");
        var other = host.InPlaceOf("k", "v1").Replace("~v1,", "~v1~x,", StringComparison.Ordinal);
        foreach (var version in new[] { "v1", "v2", "v3", "v9" })
        {
            await host.Db.StringSetAsync(host.InPlaceOf("k", version), "x");
        }

        await host.Db.StringSetAsync(other, "x");

        await host.ClearAsync();

        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            (await host.Db.KeyExistsAsync(host.InPlaceOf("k", version))).Should().BeFalse(version);
        }

        (await host.Db.KeyExistsAsync(host.InPlaceOf("k", "v9"))).Should().BeTrue("a dead version ages out");
        (await host.Db.KeyExistsAsync(other)).Should().BeTrue("another cache's key stays");
    }

    private static string L1(KeyMoveKit kit) => kit.L("k") + ":v1";

    private static string N1(KeyMoveKit kit) => kit.N("k") + ":v1";

    private static async Task SeedAsync(KeyMoveKit kit)
    {
        foreach (var key in new[] { kit.L("k"), kit.N("k"), L1(kit), N1(kit) })
        {
            await kit.Db.StringSetAsync(key, key == L1(kit) || key == N1(kit) ? "old" : "own");
        }
    }

    private static KeyMoveClient<Item> Other(KeyMoveKit kit, out PlainPathStub plain)
    {
        plain = new PlainPathStub();
        return KeyMoveClient<Item>.ForVersion(kit.Client.Parts, "v1", (key, v) => $"{kit.L(key)}:{v}", (key, v) => $"{kit.N(key)}:{v}", plain);
    }
}
