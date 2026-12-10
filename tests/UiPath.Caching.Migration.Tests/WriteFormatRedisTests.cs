using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The per-group write format over real routers: the stored bytes, the downgrade and a switched group that never reaches the source.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class WriteFormatRedisTests(RedisFixture fixture) : IAsyncLifetime
{
    private const long WriteBudget = 1500;
    private const long RemovalBudget = 450;
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";
    private const string ConditionTimedOut = "The awaited condition did not hold within the wait limit.";
    private const string StepTimedOut = "A step did not finish within the wait limit: a clock advance or a call it runs kept going.";
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan ViewInterval = TimeSpan.FromMilliseconds(411);
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    private readonly string _cacheName = $"Wf{Guid.NewGuid():N}"[..12];
    private readonly string _app = $"wf{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];
    private readonly List<ManualTimeProvider> _clocks = [];
    private readonly HashSet<ServiceProvider> _formatViewsArmed = [];
    private ConnectionMultiplexer? _redis;
    private DateTimeOffset _serverTime;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _redis!.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
            _serverTime = await _redis.GetServer(_redis.GetEndPoints()[0]).TimeAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        // A node's stop waits on timers of its clock, which only moves when the test moves it, so a row that failed half way does not hang here.
        foreach (var node in _nodes)
        {
            var stopped = node.DisposeAsync().AsTask();
            await WaitAsync(() => stopped.IsCompleted, () =>
            {
                _clocks.ForEach(clock => clock.Advance(TimeSpan.FromSeconds(1)));
                return Task.CompletedTask;
            });
            await stopped;
        }

        if (_redis is not null)
        {
            var server = _redis.GetServer(_redis.GetEndPoints()[0]);
            var keys = server.Keys(pattern: $"n:{_cacheName},c:*")
                .Concat(server.Keys(pattern: $"h:{_cacheName},c:*"))
                .Concat(server.Keys(pattern: $"mg:{{{ScopeTokens.For(_app)}:*"))
                .Concat(server.Keys(pattern: $"{_app}:mg:*"));
            foreach (var key in keys)
            {
                await Db.KeyDeleteAsync(key);
            }

            // Only this test's nodes: the hash is shared with the other tests of the run.
            var hash = RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance });
            foreach (var field in await Db.HashKeysAsync(hash))
            {
                if (field.ToString().Contains(_app, StringComparison.Ordinal))
                {
                    await Db.HashDeleteAsync(hash, field);
                }
            }

            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_stack_cache_of_a_router_with_the_replay_limit_frames_the_cut_over_groups_writes_and_keeps_them_and_one_without_the_limit_does_not()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var on = (Router)NewNode("keep", () => true, () => "messagepack", replayLimit: 3).GetRequiredService<IRouter>();
        var off = (Router)NewNode("none", () => true, () => "messagepack").GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(on, Ct);
        await RouterTestBase.WaitForLibraryAsync(off, Ct);

        var kept = (RedisCache)on.Core.StartedParts!.Store;
        var bare = (RedisCache)off.Core.StartedParts!.Store;

        kept.FramesLibraryWrites.Should().BeTrue();
        kept.Should().BeAssignableTo<IWriteNotes>();
        kept.KeepsNotes.Should().BeTrue("the provider starts the replay once the frame writes are set");
        bare.KeepsNotes.Should().BeFalse();
        bare.FramesLibraryWrites.Should().BeFalse("with the limit at zero the router's path is what it was: no frames, no stamps, no tombstones");
    }

    [Theory]
    [InlineData(3, true)]
    [InlineData(0, false)]
    public async Task A_removal_of_a_cut_over_group_leaves_a_stamped_tombstone_only_with_the_limit_set(int limit, bool tombstone)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var clock = new ManualTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var node = NewNode($"tomb{limit}", () => true, () => "messagepack", clock: clock, replayLimit: limit);
        var router = (Router)node.GetRequiredService<IRouter>();
        var cache = Cache(node);
        List<long> value = [1];
        await cache.SetAsync("early", value, Lifetime, Ct);
        (await cache.RemoveAsync("early", Ct)).Should().BeTrue();
        (await Db.KeyExistsAsync(RedisKeyOf("early"))).Should().BeFalse("before the switch the source's key is deleted as before");

        await UseSwitchedFormatAsync(router, clock);
        await cache.SetAsync("late", value, Lifetime, Ct);
        (await cache.RemoveAsync("late", Ct)).Should().BeTrue();

        var stored = await Db.StringGetAsync(RedisKeyOf("late"));
        stored.IsNull.Should().Be(!tombstone);
        if (tombstone)
        {
            TombstoneValue.Is(stored).Should().BeTrue();
            (await cache.ContainsAsync("late", Ct)).Should().BeFalse("a tombstone reads as a miss");
            (await cache.GetAsync("late", Ct)).Should().BeNull();
            (await Db.KeyTimeToLiveAsync(RedisKeyOf("late")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9)).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(10));
        }
    }

    [Fact]
    public async Task After_a_removal_the_origin_runs_once_for_the_next_reads_and_the_value_it_made_is_kept()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var (cache, _, _) = await RemovedKeyAsync("fill");
        var runs = 0;
        Task<List<long>?> Factory(CancellationToken token)
        {
            runs++;
            return Task.FromResult<List<long>?>([9]);
        }

        (await cache.GetOrAddAsync("late", Factory, Ct)).Should().Equal(9);
        (await cache.GetOrAddAsync("late", Factory, Ct)).Should().Equal(9);

        runs.Should().Be(1, "the origin ran after the removal, so its value replaces the tombstone and the second read finds it");
        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("late"))).Should().BeFalse();
    }

    [Fact]
    public async Task Writes_made_through_the_router_while_redis_is_down_reach_redis_after_it_is_back()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        using var proxy = new ToggleProxy(fixture.ConnectionString);

        var (node, router, cache, store, clock) = await StampedNodeAsync("outage", proxy.Endpoint);
        List<long> before = [1];
        await cache.SetAsync("gone", before, Lifetime, Ct);

        // A set replaces a stored value only when it is stamped more than the guard later, so the first value carries a stamp from before.
        var older = new CachePolicy { Serializer = new SerializerPolicy { Write = "messagepack" } };
        var olderStamp = (await ServerNowAsync()).ToUnixTimeMilliseconds() - 5000;
        (await ((IReplayTier)store).ReplaySetAsync(CacheKey.Verbatim(RedisKeyOf("late")), before, DateTimeOffset.MaxValue, older, olderStamp, Ct)).Should().Be(ReplayAnswer.Written);
        EntryFrame.TryReadWriteStamp((await Bytes("late"))!, out _).Should().BeTrue("the group has cut over, so its writes are framed and stamped");

        proxy.Cut();
        await WaitAsync(() => !store.IsConnected);
        List<long> after = [2];
        await cache.RemoveAsync("gone", Ct);
        await cache.SetAsync("late", after, Lifetime, Ct);
        await cache.SetAsync("fresh", after, Lifetime, Ct);
        store.ReplayQueued.Should().Be(3, "each write made while Redis was down was kept");

        proxy.Restore();
        // The clock is moved only while connected: the format service retries a failed tick without pause on a clock that does not move.
        await WaitAsync(() => store.IsConnected);
        var negotiation = router.Core.StartedParts!.Started.OfType<FormatNegotiationService>().Single();
        await BoundedAsync(() => CatchUpAsync(clock), Ct);
        clock.Advance(TimeSpan.FromMilliseconds(10));
        await WaitAsync(() => store.ReplayQueued == 0, async () =>
        {
            await CatchUpAsync(clock);
            await negotiation.TickAsync(Ct);
        });

        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("gone"))).Should().BeTrue("the removal made while down landed as a tombstone");
        (await ReadStoredAsync(store, "late")).Should().Equal(after, "the set made while down replaced the older value");
        (await ReadStoredAsync(store, "fresh")).Should().Equal(after);

        // The node's stop waits on timers of the clock that only the test moves.
        var stopped = node.DisposeAsync().AsTask();
        await WaitAsync(() => stopped.IsCompleted, () =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task A_write_and_a_removal_through_the_library_path_with_the_limit_off_stay_within_their_budget()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode("pin", () => true, () => "messagepack");
        var store = (RedisCache)((Router)node.GetRequiredService<IRouter>()).Core.StartedParts!.Store;
        var client = new LibraryPathClient<List<long>>(store, new FakeConnection(), RedisKeyOf, TimeSpan.FromSeconds(1));
        List<long> value = [1];

        var write = await SmallestAsync(() => client.SetAsync("pin", value, null, Ct));
        var removal = await SmallestAsync(() => client.RemoveAsync("pin", Ct));

        write.Should().BeLessThanOrEqualTo(WriteBudget);
        removal.Should().BeLessThanOrEqualTo(RemovalBudget);
    }

    [Fact]
    public async Task A_removed_key_has_no_life_and_a_create_or_add_over_its_tombstone_writes_the_value()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var (cache, store, clock) = await RemovedKeyAsync("absent");

        (await cache.TimeToLiveAsync("late", Ct)).Should().BeNull("a tombstone has no life to report");
        (await cache.ExpireTimeAsync("late", Ct)).Should().BeNull();
        var read = await store.ReadSnapshotAsync<List<long>>(CacheKey.Verbatim(RedisKeyOf("late")), null, Ct);
        read.Outcome.Should().Be(SnapshotOutcome.Absent, "a tombstone is a miss, not bytes no serializer owns");
        (await RunAsync(cache.TryAddAsync("late", [1], Lifetime, Ct), clock)).Should().BeTrue("the key is absent, so an add writes it");
        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("late"))).Should().BeFalse();

        (await cache.RemoveAsync("late", Ct)).Should().BeTrue();
        (await RunAsync(((RoutedCache<List<long>>)cache).TryCreateAsync("late", [2], default, Ct), clock)).Should().Be(AddOutcome.Added, "a create over a tombstone is a create");
    }

    [Fact]
    public async Task A_batch_removal_leaves_a_tombstone_for_every_key()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var (cache, _, _) = await RemovedKeyAsync("batch");
        List<long> value = [1];
        await cache.SetAsync("one", value, Lifetime, Ct);
        await cache.SetAsync("two", value, Lifetime, Ct);

        await cache.RemoveAsync(new CacheKey[] { "one", "two" }, Ct);

        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("one"))).Should().BeTrue("a removal in a batch is a removal, and leaves the same mark");
        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("two"))).Should().BeTrue();
    }

    [Fact]
    public async Task A_batch_that_writes_or_removes_a_key_forgets_the_note_of_that_key()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var (_, _, cache, store, _) = await StampedNodeAsync("forget");
        var policy = new CachePolicy { Serializer = new SerializerPolicy { Write = "messagepack" } };
        List<long> value = [1];
        var notes = (IWriteNotes)store;

        // A note is sent the moment it is taken while the connection is up, so its send waits here and the notes stay counted.
        using var release = new ManualResetEventSlim();
        WriteHold Current()
        {
            release.Wait(Ct);
            return new WriteHold(policy, null);
        }

        foreach (var key in new[] { "a", "b", "c" })
        {
            notes.NoteWrite(CacheKey.Verbatim(RedisKeyOf(key)), value, DateTimeOffset.MaxValue, policy, Current, null, Ct).Should().NotBeNull();
        }

        store.ReplayQueued.Should().Be(3);

        await cache.SetAsync([new KeyValuePair<CacheKey, List<long>?>("a", value)], Lifetime, Ct);
        store.ReplayQueued.Should().Be(2, "a batch that writes a key may have landed, so the older note of that key must not be sent over it");

        await cache.RemoveAsync(new CacheKey[] { "b" }, Ct);
        store.ReplayQueued.Should().Be(1, "a batch that removes a key does the same");
        release.Set();
    }

    [Fact]
    public async Task Plain_hash_writes_fills_and_metadata_refreshes_use_the_selected_group_format()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var format = "messagepack";
        var clock = new ManualTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var node = NewNode("hash", () => true, () => format, clock: clock, includeHash: true);
        var router = (Router)node.GetRequiredService<IRouter>();
        var hash = router.GetHash<List<long>>("hash");
        var value = new List<long> { 1, 2, 3 };
        var fields = new Dictionary<string, List<long>?> { ["field"] = value };
        var source = new InPlaceHashSource(_redis!, _cacheName);
        var early = source.RedisKey("early");
        (await hash.SetAsync("early", fields, Lifetime, Ct)).Should().BeTrue();
        ((byte[]?)await Db.HashGetAsync(early, "field")).Should().Equal(InPlaceEnvelope.Write(value));

        await UseSwitchedFormatAsync(router, clock);

        var written = source.RedisKey("written");
        (await hash.SetAsync("written", fields, Lifetime, Ct)).Should().BeTrue();
        ((byte[]?)await Db.HashGetAsync(written, "field"))![0].Should().Be(TestFormatSerializer.Id);
        (await hash.GetOrAddAsync("fill", _ => Task.FromResult<IDictionary<string, List<long>?>>(fields), Lifetime, Ct)).Should().BeEquivalentTo(fields);
        ((byte[]?)await Db.HashGetAsync(source.RedisKey("fill"), "field"))![0].Should().Be(TestFormatSerializer.Id);
        var metadata = new Dictionary<string, string?> { ["name"] = "value" };
        (await hash.RefreshAsync("written", new HashCacheEntryOptions(TimeToLive: Lifetime, Metadata: metadata), Ct)).Should().BeTrue();
        ((byte[]?)await Db.HashGetAsync(written, KnownFieldNames.MetadataKey))![0].Should().Be(TestFormatSerializer.Id);

        format = "json";
        await PollFormatAsync(router);
        (await hash.SetAsync("written", fields, Lifetime, Ct)).Should().BeTrue();
        ((byte[]?)await Db.HashGetAsync(written, "field")).Should().Equal(InPlaceEnvelope.Write(value));
    }

    [Fact]
    public async Task Stored_bytes_stay_the_envelope_until_the_switch_then_carry_the_header_and_a_writer_back_to_json_downgrades_at_once()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var format = "messagepack";
        var node = NewNode("a", () => true, () => format);
        var cache = Cache(node);
        var value = new List<long> { 1, 2, 3 };

        await cache.SetAsync("early", value, Lifetime, Ct);

        (await Bytes("early")).Should().Equal(InPlaceEnvelope.Write(value), "no node has acknowledged the cutover yet, so the gate is closed and the group writes the envelope");
        await RefreshFormatsAsync(node, TimeSpan.FromSeconds(4));
        await cache.SetAsync("k", value, Lifetime, Ct);
        (await Bytes("k"))![0].Should().Be(TestFormatSerializer.Id, "the group is switched once every node reads the format");
        var stored = await Bytes("k");
        stored!.Skip(1).Should().Equal(JsonSerializer.SerializeToUtf8Bytes(value), "the header byte is followed by the serializer's payload");
        (await Db.KeyTimeToLiveAsync(RedisKeyOf("k")))!.Value.Should().BeCloseTo(Lifetime, TimeSpan.FromSeconds(10));
        (await Db.StringGetAsync($"mg:{{{ScopeTokens.For(_app)}:g}}:sw")).ToString().Should().Be("1", "the point of no return is recorded");
        (await cache.GetAsync("k", Ct)).Should().Equal(value, "the header format reads back through the router");
        (await Bytes("early")).Should().Equal(InPlaceEnvelope.Write(value), "a value written before the switch is not touched");

        format = "json";
        await PollFormatAsync((Router)node.GetRequiredService<IRouter>());
        await cache.SetAsync("down", value, Lifetime, Ct);

        (await Bytes("down")).Should().Equal(InPlaceEnvelope.Write(value), "a writer set back to json writes the envelope on the next write");
        (await cache.GetAsync("k", Ct)).Should().Equal(value, "a value already converted still reads");
        (await cache.GetAsync("early", Ct)).Should().Equal(value);
    }

    [Fact]
    public async Task The_key_move_writes_the_in_place_keys_in_the_format_the_group_writes_now()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var clock = new ManualTimeProvider(_serverTime);
        var node = NewNode("a", () => true, () => "messagepack", moveAlert: _ => { }, clock: clock);
        var router = (Router)node.GetRequiredService<IRouter>();
        var parts = router.Core.StartedParts!;
        var binding = parts.Binder!.Bind<List<long>>("lists")!;
        var value = new List<long> { 1, 2, 3 };

        var early = binding.InPlace.Encode(value, out var earlyLease);
        using (earlyLease)
        {
            await Db.StringSetAsync(binding.InPlaceKey("early"), early);
        }

        (await Bytes("early")).Should().Equal(InPlaceEnvelope.Write(value));

        await UseSwitchedFormatAsync(router, clock);
        var switched = binding.InPlace.Encode(value, out var switchedLease);
        using (switchedLease)
        {
            await Db.StringSetAsync(binding.InPlaceKey("switched"), switched);
        }

        var stored = await Bytes("switched");
        stored![0].Should().Be(TestFormatSerializer.Id);
        binding.InPlace.Decode(stored).Value.Should().Equal(value);
        binding.InPlace.Decode(early).Value.Should().Equal(value);
    }

    [Fact]
    public async Task A_reverse_after_the_switch_writes_the_in_place_keys_in_the_header_format()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 11, 25, 0, 0, 0, TimeSpan.Zero));
        var node = NewNode("a", () => true, () => "messagepack", moveAlert: _ => { }, clock: clock);
        var router = (Router)node.GetRequiredService<IRouter>();
        var inPlace = router.Core.StartedParts!.Binder!.Bind<Item>("lists")!.InPlace;
        await UseSwitchedFormatAsync(router, clock);

        await using var kit = await KeyMove.KeyMoveKit.CreateAsync(fixture, clock: clock, inPlace: inPlace);
        await kit.PrepareAsync("promoted", "written");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("promoted"), "v1");
        await kit.Db.StringSetAsync(kit.N("written"), "old");

        (await kit.Client.ReadAsync("promoted", Ct)).Value!.Name.Should().Be("v1");
        (await kit.Client.SetAsync("written", new Item("v2"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        foreach (var (key, expected) in new[] { ("promoted", "v1"), ("written", "v2") })
        {
            var stored = (byte[]?)await kit.Db.StringGetAsync(kit.L(key));
            stored.Should().NotBeNull(key);
            stored[0].Should().Be(TestFormatSerializer.Id, $"the reverse writes {key} in the format the group switched to");
            inPlace.Decode(stored).Value!.Name.Should().Be(expected, $"{key} decodes through the router-bound codec");
            (await kit.ExistsAsync(kit.N(key))).Should().BeFalse(key);
        }
    }

    [Fact]
    public async Task A_node_that_has_cut_over_and_asks_for_messagepack_during_a_move_switches_once_the_move_is_over_without_a_restart()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var alerts = new ConcurrentQueue<KeyMoveAlert>();
        var node = NewNode("a", () => true, () => "messagepack", moveAlert: alerts.Enqueue);
        var router = (Router)node.GetRequiredService<IRouter>();
        var cache = Cache(node);
        var routed = (RoutedCache<List<long>>)cache;
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        routed.Library.Should().BeOfType<KeyMoveClient<List<long>>>();
        var move = router.KeyMove!;
        var reader = new MoveStateReader();
        var deferred = (DeferredStateReader)typeof(KeyMoveNode).GetField("_reader", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(move)!;
        deferred.Attach(reader);
        await move.Monitor.StepAsync("g", Ct);
        move.Monitor.RulesFor("g").Acting!.State.Should().Be("S3");

        var cutover = router.Core.CutoverFor("g")!;
        router.Core.Cutovers!.Want(cutover, true);
        await router.Core.Cutovers.RefreshAsync(Ct);
        cutover.Wanted.Should().BeFalse();

        // Managed writes use their move codecs. The router's bound plain path exercises the write format selector and stores real bytes.
        var plain = ((KeyMoveClient<List<long>>)routed.Library).Parts.Plain;
        var value = new List<long> { 1, 2, 3 };

        var clock = (SignalingTimeProvider)router.Clock;
        for (var pass = 0; pass < 3; pass++)
        {
            (await plain.SetAsync("k", value, clock.ToDateTimeOffset(Lifetime), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
            (await Bytes("k")).Should().Equal(InPlaceEnvelope.Write(value), "the group's keys move, so it keeps its format");
            await RefreshFormatsAsync(node, TimeSpan.FromSeconds(4));
        }

        (await Db.KeyExistsAsync($"mg:{{{ScopeTokens.For(_app)}:g}}:sw")).Should().BeFalse("the switch was never asked for");
        alerts.Where(alert => alert.Code == "format_switch_held").Should().ContainSingle().Which.Group.Should().Be("g");

        reader.EndMove();
        await move.Monitor.StepAsync("g", Ct);
        move.Monitor.RulesFor("g").Acting!.State.Should().Be("S0");
        clock.Advance(TimeSpan.FromMilliseconds(100));
        (await cache.SetAsync("k", value, Lifetime, Ct)).Should().BeTrue();
        await RefreshFormatsAsync(node, TimeSpan.FromSeconds(4));
        (await cache.SetAsync("k", value, Lifetime, Ct)).Should().BeTrue();
        (await Bytes("k"))![0].Should().Be(TestFormatSerializer.Id, "the move is over, so the same node switches");
        (await cache.GetAsync("k", Ct)).Should().Equal(value);
    }

    [Fact]
    public async Task A_group_that_asks_for_json_never_writes_the_header_format_even_when_it_is_cut_over()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode("a", () => true, () => null);
        var cache = Cache(node);
        var value = new List<long> { 4 };

        for (var i = 0; i < 6; i++)
        {
            await cache.SetAsync($"k{i}", value, Lifetime, Ct);
            await RefreshFormatsAsync(node, TimeSpan.FromMilliseconds(500));
        }

        for (var i = 0; i < 6; i++)
        {
            (await Bytes($"k{i}")).Should().Equal(InPlaceEnvelope.Write(value));
        }

        (await Db.KeyExistsAsync($"mg:{{{ScopeTokens.For(_app)}:g}}:sw")).Should().BeFalse("nothing asked for MessagePack, so no switch was recorded");
    }

    [Fact]
    public async Task After_the_switch_a_restart_a_throwing_setting_and_a_library_that_cannot_start_never_reach_the_source_and_never_miss()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var first = NewNode("a", () => true, () => "messagepack");
        var cache = Cache(first);
        var value = new List<long> { 7, 8 };
        await cache.SetAsync("k", value, Lifetime, Ct);
        await RefreshFormatsAsync(first, TimeSpan.FromSeconds(4));
        await cache.SetAsync("k", value, Lifetime, Ct);
        (await Bytes("k"))![0].Should().Be(TestFormatSerializer.Id);
        _nodes.Remove(first);
        await first.DisposeAsync();

        var restarted = new CountingSource(new InPlaceSource(_redis!, _cacheName));
        var afterRestart = Cache(NewNode("b", () => false, () => null, () => false, source: restarted));
        (await afterRestart.GetAsync("k", Ct)).Should().Equal(value, "the switch is durable: the cutover setting is gone and the group predicate says source, and the library still answers");

        var throwing = new CountingSource(new InPlaceSource(_redis!, _cacheName));
        var afterThrow = Cache(NewNode("c", () => throw new InvalidOperationException("no setting"), () => throw new InvalidOperationException("no setting"), () => throw new InvalidOperationException("no setting"), source: throwing));
        (await afterThrow.GetAsync("k", Ct)).Should().Equal(value);
        await afterThrow.SetAsync("written", value, Lifetime, Ct);
        (await Bytes("written")).Should().Equal(InPlaceEnvelope.Write(value), "a write setting that throws writes the envelope");

        var down = new CountingSource(new InPlaceSource(_redis!, _cacheName));
        var noLibrary = Cache(NewNode("d", () => false, () => null, () => false, deadLibrary: true, source: down));
        var factoryRuns = 0;
        Task<List<long>?> Factory(CancellationToken token)
        {
            factoryRuns++;
            return Task.FromResult<List<long>?>([]);
        }

        var read = async () => await noLibrary.GetOrAddAsync("k", Factory, Ct);

        await read.Should().ThrowAsync<CacheUnavailableException>();
        (await noLibrary.SetAsync("lost", value, Lifetime, Ct)).Should().BeFalse();
        factoryRuns.Should().Be(0, "a switched group never runs the origin");
        (await Db.KeyExistsAsync(RedisKeyOf("lost"))).Should().BeFalse();
        restarted.Calls.Should().Be(0);
        throwing.Calls.Should().Be(0);
        down.Calls.Should().Be(0);
    }

    // The smallest allocation of many calls, counted on this thread until each call first waits: the share that no collection or growth landed in.
    private static async Task<long> SmallestAsync<T>(Func<ValueTask<T>> call)
    {
        for (var index = 0; index < 400; index++)
        {
            await call();
        }

        var smallest = long.MaxValue;
        for (var index = 0; index < 100; index++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var pending = call();
            smallest = Math.Min(smallest, GC.GetAllocatedBytesForCurrentThread() - before);
            await pending;
        }

        return smallest;
    }

    // The reconnect of the client takes the time it takes, so the wait is on the state and not on a delay; the limit only ends a test that would never finish.
    private static async Task WaitAsync(Func<bool> done, Func<Task>? step = null)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        limit.CancelAfter(WaitLimit);
        while (!done())
        {
            if (step is not null)
            {
                await BoundedAsync(step, limit.Token);
            }

            await Task.Yield();
            if (limit.IsCancellationRequested)
            {
                Assert.Fail(ConditionTimedOut);
            }
        }
    }

    // A step runs off the test thread, so one that never returns, such as a clock advance whose timers keep running, fails the test instead of hanging it.
    private static async Task BoundedAsync(Func<Task> step, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(WaitLimit);
        try
        {
            await Task.Run(step, CancellationToken.None).WaitAsync(limit.Token);
        }
        catch (OperationCanceledException) when (!Ct.IsCancellationRequested)
        {
            Assert.Fail(StepTimedOut);
        }
    }

    private static ICache<List<long>> Cache(ServiceProvider node) => node.GetRequiredService<IRouter>().Get<List<long>>("lists");

    private static Task PollFormatAsync(Router router) => router.Core.Cutovers!.WriteFormat!.RefreshAsync(Ct).AsTask();

    // A call that waits on a timer of the fake clock ends when the clock moves, so a regression in it fails the assertion after it and does not hang.
    private static async Task<T> RunAsync<T>(ValueTask<T> call, ManualTimeProvider clock)
    {
        var pending = call.AsTask();
        await WaitAsync(() => pending.IsCompleted, () =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return Task.CompletedTask;
        });
        return await pending;
    }

    // A stamp needs a clock within a second of the server's, and the switch advances the clock by 4 seconds, so it starts that far behind.
    private async Task<(ServiceProvider Node, Router Router, ICache<List<long>> Cache, RedisCache Store, ManualTimeProvider Clock)> StampedNodeAsync(string name, string? libraryEndpoint = null)
    {
        var clock = new ManualTimeProvider(await ServerNowAsync() - TimeSpan.FromSeconds(4));
        var node = NewNode(name, () => true, () => "messagepack", clock: clock, replayLimit: 3, libraryEndpoint: libraryEndpoint);
        var router = (Router)node.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        await UseSwitchedFormatAsync(router, clock);
        await CatchUpAsync(clock);
        await router.Core.StartedParts!.Started.OfType<FormatNegotiationService>().Single().TickAsync(Ct);
        return (node, router, Cache(node), (RedisCache)router.Core.StartedParts!.Store, clock);
    }

    private async Task<(ICache<List<long>> Cache, RedisCache Store, ManualTimeProvider Clock)> RemovedKeyAsync(string name)
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var node = NewNode(name, () => true, () => "messagepack", clock: clock, replayLimit: 3);
        var router = (Router)node.GetRequiredService<IRouter>();
        var cache = Cache(node);
        await UseSwitchedFormatAsync(router, clock);
        List<long> value = [1];
        await cache.SetAsync("late", value, Lifetime, Ct);
        (await cache.RemoveAsync("late", Ct)).Should().BeTrue();
        TombstoneValue.Is(await Db.StringGetAsync(RedisKeyOf("late"))).Should().BeTrue("the removal of a cut-over group's key leaves a tombstone");
        return (cache, (RedisCache)router.Core.StartedParts!.Store, clock);
    }

    // The router holds a key whose write was unknown for the window, so the stored value is read from the cache that holds it.
    private async Task<List<long>?> ReadStoredAsync(RedisCache store, string key) =>
        (await store.ReadSnapshotAsync<List<long>>(CacheKey.Verbatim(RedisKeyOf(key)), null, Ct)).Entry?.Value;

    private async Task<DateTimeOffset> ServerNowAsync() => await _redis!.GetServer(_redis.GetEndPoints()[0]).TimeAsync();

    // The clock of the node runs only when the test advances it, so it is brought up to the server's, the way a clock that runs keeps near it.
    private async Task CatchUpAsync(ManualTimeProvider clock)
    {
        var gap = await ServerNowAsync() - clock.GetUtcNow();
        if (gap > TimeSpan.Zero)
        {
            clock.Advance(gap);
        }
    }

    private async Task RefreshFormatsAsync(ServiceProvider node, TimeSpan by)
    {
        var router = (Router)node.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        var clock = (SignalingTimeProvider)router.Clock;
        // Task.Delay arms its timer in whole milliseconds, so the shortest jittered view delay can land just below 0.8 x the interval.
        var earliest = (ViewInterval * 0.8) - TimeSpan.FromMilliseconds(1);
        var latest = ViewInterval * 1.2;
        bool IsViewTimer(TimeSpan delay) => delay >= earliest && delay <= latest;

        (await router.Advertiser!.WriteAsync(Ct)).Should().BeTrue();
        await router.Core.Cutovers!.RefreshAsync(Ct);
        if (_formatViewsArmed.Add(node))
        {
            await clock.WaitForTimerAsync(IsViewTimer, Ct);
        }

        clock.Advance(latest);
        await clock.WaitForTimerAsync(IsViewTimer, Ct);
        clock.Advance(by);
        await clock.WaitForTimerAsync(IsViewTimer, Ct);
    }

    private async Task UseSwitchedFormatAsync(Router router, ManualTimeProvider clock)
    {
        var cutover = router.Core.CutoverFor("g")!;
        var cutovers = router.Core.Cutovers!;
        await Db.StringSetAsync($"mg:{{{ScopeTokens.For(_app)}:g}}:sw", "1");
        cutovers.Want(cutover, true);
        (await router.Advertiser!.WriteAsync(Ct)).Should().BeTrue();
        await cutovers.RefreshAsync(Ct);
        cutovers.HoldFor(cutover).Should().BeNull();

        var negotiation = router.Core.StartedParts!.Started.OfType<FormatNegotiationService>().Single();
        await negotiation.TickAsync(Ct);
        clock.Advance(TimeSpan.FromSeconds(4));
        await negotiation.TickAsync(Ct);
    }

    private async Task<byte[]?> Bytes(string key) => (byte[]?)await Db.StringGetAsync(RedisKeyOf(key));

    private string RedisKeyOf(string key) => $"n:{_cacheName},c:{key}";

    private ServiceProvider NewNode(string name, Func<bool> cutOver, Func<string?> format, Func<bool>? useLibrary = null, bool deadLibrary = false, ISourceCache<List<long>>? source = null, Action<KeyMoveAlert>? moveAlert = null, TimeProvider? clock = null, bool includeHash = false, int replayLimit = 0, string? libraryEndpoint = null)
    {
        if (clock is ManualTimeProvider manual)
        {
            _clocks.Add(manual);
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Redis:DisconnectedWriteReplayLimit"] = replayLimit > 0 ? replayLimit.ToString(CultureInfo.InvariantCulture) : null,
            ["Caching:KeyNamespace"] = _app,
            ["Caching:SourceUri"] = $"urn:router-{name}-{_app}",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = deadLibrary ? "127.0.0.1:1" : $"{libraryEndpoint ?? fixture.ConnectionString},name=wf{name}",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:Redis:FormatNegotiation:AdvertiseInterval"] = "00:00:01",
            ["Caching:Redis:FormatNegotiation:ViewInterval"] = ViewInterval.ToString("c"),
            ["Caching:Redis:FormatNegotiation:LivenessWindow"] = "00:00:02",
            ["Caching:Redis:FormatNegotiation:UpgradeHold"] = "00:00:04",
            ["Caching:Redis:FormatNegotiation:MaxViewAge"] = "00:00:20",
        }).Build();
        var inPlace = source ?? new InPlaceSource(_redis!, _cacheName);
        var redisKey = new InPlaceSource(_redis!, _cacheName).RedisKey;
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock ?? new SignalingTimeProvider(_serverTime));

        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection();
            if (moveAlert is not null)
            {
                builder.AddRedis();
            }
        });
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<List<long>>
                    {
                        Name = "lists",
                        Group = "g",
                        Source = inPlace,
                        RedisKey = redisKey,
                        LocalCap = TimeSpan.Zero,
                        DefaultExpiry = Lifetime,
                    })
                    .UseLibraryWhen(_ => (useLibrary ?? (() => true))())
                    .UseCutoverWhen(_ => cutOver())
                    .UseEnvelope(new InPlaceEnvelopeProxy())
                    .UseValueSerializers(stack => stack.AddValueSerializer("messagepack", [TestFormatSerializer.Id], _ => new TestFormatSerializer()))
                    .UseWriteFormatWhen(_ => format());
                if (includeHash)
                {
                    var hash = new InPlaceHashSource(_redis!, _cacheName);
                    router.AddHash(new RouterHashCacheRegistration<List<long>> { Name = "hash", Group = "g", Source = hash, RedisKey = hash.RedisKey });
                }

                if (deadLibrary)
                {
                    router.UseSourceConnection(() => Db);
                }

                if (moveAlert is not null)
                {
                    RegisterMove(router, moveAlert);
                }
            });
        var provider = services.BuildServiceProvider();
        _nodes.Add(provider);
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }

    private void RegisterMove(RouterBuilder router, Action<KeyMoveAlert> alert)
    {
        var inPlace = RedisKeyOf(string.Empty);
        var standard = $"{_app}:standard:";
        router.UseKeyMove(new FixedStage(), moves => moves.UseLibraryKeyPrefix($"{_app}:").AddGroup("g", listed: true).OnAlert(alert)
            .AddCache(new KeyMoveCacheRegistration
            {
                Name = "lists",
                Group = "g",
                InPlacePattern = inPlace + "*",
                ParseInPlaceKey = key => key.StartsWith(inPlace, StringComparison.Ordinal) ? key[inPlace.Length..] : null,
                StandardKeyFormat = new DelegateStandardKeyFormat(standard + "*", key => standard + key, key => key.StartsWith(standard, StringComparison.Ordinal) ? key[standard.Length..] : null),
            }));
    }

    private sealed class FixedStage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    private sealed class MoveStateReader : IStateReader
    {
        private StateRecord _state = new("S3", "fwd", 1, "moving", true, 1, string.Empty, 7, "lists", string.Empty, "moving", string.Empty, string.Empty, string.Empty);

        public void EndMove() => Volatile.Write(ref _state, _state with { State = "S0", Ep = 2, Id = "ended", AllAck = "ended" });

        public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => Task.FromResult<StateRecord?>(Volatile.Read(ref _state));

        public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => Task.FromResult<ControlSample?>(null);

        public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => Task.FromResult<ControlSample?>(null);
    }
}
