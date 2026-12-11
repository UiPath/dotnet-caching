using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;
using Got = UiPath.Caching.Tests.Redis.FrameHarness.Got;

namespace UiPath.Caching.Tests.Redis;

// Frames are written raw. The UTC clock moves back before any time passes, so a wall-clock eviction cannot hide the
// defect. The key has a TTL of 61 seconds and a window of 60, so its logical life is one second; Redis counts the TTL
// on real time, so the seconds that only the fake clock saw are set on the key by hand.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class AdoptedFrameClockIntegrationTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan HalfSecond = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan Passed = FrameHarness.Passed;
    private static readonly TimeSpan Left = FrameHarness.Left;
    private static readonly TimeSpan SoonDue = TimeSpan.FromSeconds(1.9);

    public enum Reading
    {
        Get,
        Entry,
        SpanGet,
        SpanEntry,
        BatchGet,
        BatchEntry,
        Probe,
        BatchProbe,
    }

    public enum Road
    {
        InnerEntry,
        BatchRead,
        PeerSetReread,
        OuterLayeredCache,
        RehydrateAdoption,
    }

    public enum Answer
    {
        TryFill,
        SetIfChanged,
        GetOrAddFill,
        BatchFill,
        HealedUnreadable,
    }

    public enum Generated
    {
        AValue,
        Nothing,
    }

    public enum FactoryOn
    {
        RedisTier,
        LayeredCache,
        Both,
    }

    public enum Plain
    {
        PlainValue,
        FrameWithoutBitZero,
    }

    public static TheoryData<Reading, Scripts> AllReads => Cross(Enum.GetValues<Reading>());

    public static TheoryData<Road, Scripts> AllRoads => Cross(Enum.GetValues<Road>());

    public static TheoryData<Answer, Scripts> AllAnswers => Cross(Enum.GetValues<Answer>());

    public static TheoryData<Generated, Scripts> AllGenerated => Cross(Enum.GetValues<Generated>());

    public static TheoryData<FactoryOn, Scripts> AllFactories => Cross(Enum.GetValues<FactoryOn>());

    public static TheoryData<Plain, Scripts> AllPlains => Cross(Enum.GetValues<Plain>());

    public static TheoryData<Scripts> BothScripts => [Scripts.Off, Scripts.On];

    internal static CancellationToken Ct => TestContext.Current.CancellationToken;

    // MB1, MB3, MB4: the reviewer's case.
    [Theory]
    [MemberData(nameof(AllReads))]
    public async Task After_adoption_a_UTC_step_back_keeps_no_frame_past_its_logical_life(Reading read, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var cache = h.Layered;
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");
        var adopted = await ReadAsync(cache, read, key);
        adopted.Value.Should().Be("A");
        if (adopted.Expiration is { } expiration)
        {
            expiration.Should().BeCloseTo(h.Time.GetUtcNow() + FrameHarness.Life, FrameHarness.Slack);
        }

        h.StepBackThenAdvance(HalfSecond);
        h.ClearLog();
        var held = await ReadAsync(cache, read, key);

        held.Should().Match<Got>(g => g.Value == "A" && !g.Generated);
        h.TakeLog().Should().BeEmpty("with half a second gone the read is a local hit");

        h.Time.Advance(Passed - HalfSecond);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, cache, read, key);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_frame_from_a_different_clock_is_read_from_the_inner_tier_each_time(bool nested)
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off);
        var offset = TimeSpan.FromSeconds(1_000);
        var upperClock = new ManualTimeProvider(h.Time.GetUtcNow());
        h.Time.Advance(offset);
        h.Time.StepUtc(-offset);
        var inner = h.Build(h.Redis, clock: upperClock);
        var node = nested ? h.Build(inner.Cache, clock: upperClock) : inner;
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");

        (await node.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("A");
        var kept = inner.Holds(key) || node.Holds(key);
        h.ClearLog();
        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        var freshRead = h.TakeLog();

        upperClock.StepUtc(-TimeSpan.FromSeconds(10));
        upperClock.Advance(Passed);
        h.Time.Advance(Passed);
        await h.LeaveServerAsync(raw, Left);

        await ShouldMissAsync(h, node.Cache, Reading.Get, key);
        kept.Should().BeFalse();
        freshRead.Should().NotBeEmpty("the frame is read from the inner tier even while it is fresh");
    }

    // MB4
    [Theory]
    [MemberData(nameof(BothScripts))]
    public async Task After_adoption_the_TTL_commands_answer_from_the_bound(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var cache = h.Layered;
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");

        h.StepBackThenAdvance(HalfSecond);
        h.ClearLog();
        var ttl = await cache.TimeToLiveAsync<string>(key, Ct);
        var expires = await cache.ExpireTimeAsync<string>(key, Ct);

        ttl.Should().NotBeNull().And.Subject.Should().BeLessThanOrEqualTo(FrameHarness.Life - HalfSecond);
        expires.Should().BeCloseTo(h.Time.GetUtcNow() + ttl!.Value, TimeSpan.FromMilliseconds(50));
        h.TakeLog().Should().BeEmpty("both answer from the local entry");

        h.Time.Advance(Passed - HalfSecond);
        await h.LeaveServerAsync(raw, Left);
        h.ClearLog();
        await cache.TimeToLiveAsync<string>(key, Ct);
        h.TakeLog().Should().NotBeEmpty("after the bound the TTL asks Redis");
        h.ClearLog();
        await cache.ExpireTimeAsync<string>(key, Ct);
        h.TakeLog().Should().NotBeEmpty("after the bound the expiration asks Redis");
    }

    // MB3
    [Theory]
    [MemberData(nameof(AllRoads))]
    public async Task A_copy_adopted_on_every_road_carries_its_bounds(Road road, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");
        MultilayerCache cache;
        switch (road)
        {
            case Road.InnerEntry:
                cache = h.Build(h.Redis).Cache;
                (await cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("A");
                break;
            case Road.BatchRead:
                cache = h.Build(h.Redis).Cache;
                (await cache.GetAsync<string>([key], null, Ct))[0].Value.Should().Be("A");
                break;
            case Road.PeerSetReread:
                var node = h.Build(h.Redis, broadcast: true);
                cache = node.Cache;
                (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
                await h.StoreWindowedAsync(raw, "B");
                node.Deliver(node.PeerEvents.Create(KnownCacheProviderNames.InMemoryRedis, KnownEventTypes.CacheSet, new CacheEventData(key.Name)));
                await CachePeers.Reported(node.Cache, node.Telemetry, 1);
                break;
            case Road.RehydrateAdoption:
                var rehydrating = h.Build(h.Redis);
                cache = rehydrating.Cache;
                await h.Db.KeyDeleteAsync(raw);
                var shortLife = RehydratePolicy(TimeSpan.FromSeconds(2), 0.9);
                (await cache.GetOrAddAsync<string>(key, (Func<CancellationToken, Task<string?>>)(_ => Task.FromResult<string?>("G")), shortLife, Ct)).Should().Be("G");
                // The copy is due for a rehydrate and the key now holds the windowed frame, so the adoption read finds it.
                await h.StoreWindowedAsync(raw, "A");
                h.Time.Advance(SoonDue);
                var generatedAgain = 0;
                Task<string?> Generate(CancellationToken _)
                {
                    Interlocked.Increment(ref generatedAgain);
                    return Task.FromResult<string?>("generated");
                }

                (await cache.GetOrAddAsync<string>(key, (Func<CancellationToken, Task<string?>>)Generate, shortLife, Ct)).Should().Be("G", "the local copy answers");
                await EventAsync(rehydrating, "uipath.caching.rehydrate.adopted");
                generatedAgain.Should().Be(0, "the rehydrate adopted the frame instead of generating");
                rehydrating.Entry(key).Should().BeAssignableTo<ObservedEntry>("the adoption keeps the entry with its bounds");
                break;
            default:
                var inner = h.Build(h.Redis);
                cache = h.Build(inner.Cache).Cache;
                (await cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("A");
                break;
        }

        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, cache, Reading.Get, key);
    }

    // MB3, LS1 to LS4
    [Theory]
    [MemberData(nameof(AllAnswers))]
    public async Task After_a_windowed_frame_an_Existed_or_Unchanged_answer_keeps_no_local_copy(Answer answer, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, redis: o =>
        {
            o.RemoveTombstone = TimeSpan.FromSeconds(30);
            o.RemoveUnreadable = false;
        });
        var node = h.Build(h.Redis);
        var cache = node.Cache;
        var (key, raw) = await h.KeyAsync();
        string? caller = null;
        DateTimeOffset? answered = null;
        if (answer is Answer.TryFill or Answer.SetIfChanged)
        {
            await h.StoreWindowedAsync(raw, "A");
        }
        else
        {
            await h.Db.KeyDeleteAsync(raw);
        }

        switch (answer)
        {
            case Answer.TryFill:
                var fill = await cache.TryFillAsync(key, "filler", FrameHarness.Long, null, Ct);
                fill.Outcome.Should().Be(FillOutcome.Existed);
                (caller, answered) = (fill.Existing, fill.Expiration);
                break;
            case Answer.SetIfChanged:
                var change = await cache.SetIfChangedAsync(key, "A", StringComparer.Ordinal, FrameHarness.Long, null, Ct);
                change.Outcome.Should().Be(ChangeOutcome.Unchanged);
                (caller, answered) = (change.Current, change.Expiration);
                break;
            case Answer.GetOrAddFill:
                caller = await cache.GetOrAddAsync<string>(key, async _ => await GenerateOverAsync(h, raw), FrameHarness.Long, Ct);
                break;
            case Answer.BatchFill:
                var batch = await cache.GetOrAddAsync<string, int>([new(key, 1)], async (states, _) => [.. states.Select(s => new KeyValuePair<int, string?>(s, GenerateOverAsync(h, raw).GetAwaiter().GetResult()))], FrameHarness.Long, null, Ct);
                caller = batch[0].Value;
                break;
            case Answer.HealedUnreadable:
                // The generator leaves bytes no serializer reads, so the fill answers Unreadable and goes to heal them. The frame lands
                // just before the heal's own read of the key, which then finds the winner and answers Existed. The fill's own read
                // of the winner is a transaction too, unless its script answers, so the heal's is the first one after those.
                var unreadable = false;
                var transactions = 0;
                var fillTransactions = h.Redis.RewriteScriptsOn ? 0 : 1;
                var healed = 0;
                h.Log.OnCommand = command =>
                {
                    if (command == "MULTI" && Volatile.Read(ref unreadable) && Interlocked.Increment(ref transactions) == fillTransactions + 1)
                    {
                        h.StoreWindowed(raw, "A");
                        Interlocked.Increment(ref healed);
                    }
                };
                try
                {
                    caller = await cache.GetOrAddAsync<string>(
                        key,
                        async _ =>
                        {
                            await h.Db.StringSetAsync(raw, "not json{", TimeSpan.FromHours(1));
                            Volatile.Write(ref unreadable, true);
                            return "generated";
                        },
                        FrameHarness.Long,
                        Ct);
                }
                finally
                {
                    h.Log.OnCommand = null;
                }

                healed.Should().Be(1, "the frame was stored before the heal's read of the key");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(answer));
        }

        caller.Should().Be("A");

        answered?.Should().BeCloseTo(h.Time.GetUtcNow() + FrameHarness.Life, FrameHarness.Slack, "the answer of the Redis tier still holds the logical expiration");
        node.Holds(key).Should().BeFalse();

        h.ClearLog();
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        // Today's read first; the anchored read follows only when that one cannot end the frame (Task 2.3, G3).
        FrameHarness.ReadSends(h.TakeLog()).Should().BeInRange(1, 2, "the next read sends one entry read");
        node.Entry(key).Should().BeAssignableTo<ObservedEntry>("and adopts with bounds");

        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, cache, Reading.Get, key);
    }

    // MB3, KT1, the control
    [Theory]
    [MemberData(nameof(BothScripts))]
    public async Task Before_any_windowed_frame_an_Existed_answer_is_adopted_as_today(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var node = h.Build(h.Redis);
        var (key, raw) = await h.KeyAsync();
        await h.StorePlainAsync(raw, "A", TimeSpan.FromMinutes(30));

        var fill = await node.Cache.TryFillAsync(key, "filler", FrameHarness.Long, null, Ct);

        fill.Outcome.Should().Be(FillOutcome.Existed);
        ((IFrameTier)h.Redis).MetWindowedFrame.Should().BeFalse();
        node.Holds(key).Should().BeTrue("the copy is kept under the answer's deadline");
        h.ClearLog();
        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(h.Time.GetUtcNow() + TimeSpan.FromMinutes(30), FrameHarness.Slack);
        h.TakeLog().Should().BeEmpty();
    }

    // MB2, OD37
    [Theory]
    [MemberData(nameof(AllFactories))]
    public async Task With_a_custom_entry_factory_a_windowed_frame_still_gets_the_librarys_entry(FactoryOn on, Scripts scripts)
    {
        var factory = new CountingFactory();
        await using var h = await FrameHarness.StartAsync(
            fixture,
            scripts,
            redis: o => o.EntryFactory = on is FactoryOn.RedisTier or FactoryOn.Both ? factory : null,
            layered: o => o.EntryFactory = on is FactoryOn.LayeredCache or FactoryOn.Both ? factory : null);
        var cache = h.Layered;
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");

        var entry = await cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        entry.Should().BeAssignableTo<ObservedEntry>("the factory is not asked for a windowed frame");
        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, cache, Reading.Get, key);

        var (plainKey, plainRaw) = await h.KeyAsync();
        await h.StorePlainAsync(plainRaw, "P", TimeSpan.FromMinutes(30));
        (await cache.GetAsync<string>(plainKey, null, Ct)).Should().Be("P");
        await cache.GetOrAddAsync<string>((await h.KeyAsync()).Key, _ => Task.FromResult<string?>("G"), FrameHarness.Long, null, Ct);
        factory.Created.Should().BeGreaterThan(0, "a plain value still gets the factory's entry");
    }

    // MB9, DA17, the control
    [Theory]
    [MemberData(nameof(AllPlains))]
    public async Task A_plain_value_after_adoption_behaves_as_today(Plain plain, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var cache = h.Layered;
        var (key, raw) = await h.KeyAsync();
        var inner = ((IByteCodecCache)h.Redis).Encode("A", null);
        var bytes = plain == Plain.PlainValue ? inner : EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null));
        (await h.Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        (await h.Db.KeyExpireAsync(raw, TimeSpan.FromSeconds(61))).Should().BeTrue();
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");

        h.StepBackThenAdvance(TimeSpan.FromSeconds(5));
        h.Time.Advance(TimeSpan.FromSeconds(55));
        h.ClearLog();

        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A", "the UTC deadline has not come: the named limit DA17");
        h.TakeLog().Should().BeEmpty();
    }

    // MB8, OW3
    [Theory]
    [MemberData(nameof(AllGenerated))]
    public async Task A_rehydrate_of_an_observed_entry_writes_only_its_generators_value(Generated generated, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, layered: o => o.CacheNullValues = true);
        var node = h.Build(h.Redis, configure: o => o.CacheNullValues = true);
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");
        var frame = (byte[])(await h.Db.StringGetAsync(raw))!;
        // The adopted copy has about Life left, so a duration of four lives puts it well past the threshold.
        var policy = RehydratePolicy(FrameHarness.Life * 4, 0.5);
        var ran = 0;
        Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref ran);
            return Task.FromResult<string?>(generated == Generated.AValue ? "generated" : null);
        }

        var generate = (Func<CancellationToken, Task<string?>>)Generate;
        // Adopt the frame before giving the cache a generator that can start a rehydrate.
        (await node.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("A");
        ran.Should().Be(0);
        node.Entry(key).Should().BeAssignableTo<ObservedEntry>("the local entry is the observed one");

        h.StepBackThenAdvance(HalfSecond);
        h.ClearLog();
        (await node.Cache.GetOrAddAsync<string>(key, generate, policy, Ct)).Should().Be("A", "the local copy answers while the rehydrate runs");
        await EventAsync(node, "uipath.caching.rehydrate.succeeded");

        ran.Should().Be(1);
        var writes = h.TakeLog(writes: true).Where(c => c is "SET" or "EVAL" or "EVALSHA").ToList();
        writes.Should().ContainSingle("the generator's value is the only write");
        var stored = (byte[]?)await h.Db.StringGetAsync(raw);
        stored.Should().NotEqual(frame, "the bytes that came out of the frame are written nowhere");
        if (generated == Generated.AValue)
        {
            stored.Should().Equal(((IByteCodecCache)h.Redis).Encode("generated", null));
        }
        else
        {
            stored.Should().BeEmpty("the empty marker");
        }
    }

    [Fact]
    public async Task A_local_miss_reads_Redis_with_one_GET_and_keeps_the_value_until_the_frame_deadline()
    {
        await using var rig = new FrameWriteRig(fixture);
        var clock = new ManualTimeProvider(rig.Manual.GetUtcNow());
        var (writer, reader) = await ClientNodesAsync(rig, clock);
        var cache = reader.Layered;
        CacheKey key = $"lm:{Guid.NewGuid():N}";
        (await writer.Cache.SetAsync(key, "A", FrameHarness.Life, null, Ct)).Should().BeTrue();
        var deadline = clock.GetUtcNow() + FrameHarness.Life;
        rig.Log.Take();

        var entry = await cache.GetCacheEntryAsync<string>(key, null, Ct);

        Reads(rig).Should().Equal("GET");
        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(deadline, TimeSpan.FromSeconds(1), "the deadline in the value");

        clock.Advance(FrameHarness.Life - TimeSpan.FromSeconds(1));
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        Reads(rig).Should().BeEmpty("the local copy answers until the frame deadline");

        clock.Advance(TimeSpan.FromSeconds(2));
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A", "the frame ended on this node's clock, so the server's TTL judges the key, which still lives");
        Reads(rig).Should().Equal(["GET", "PTTL"], "the local copy ended at the frame deadline");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_GetOrAdd_miss_sends_no_PTTL(bool held)
    {
        await using var rig = new FrameWriteRig(fixture);
        var (writer, reader) = await ClientNodesAsync(rig, new ManualTimeProvider(rig.Manual.GetUtcNow()));
        CacheKey key = $"gm:{Guid.NewGuid():N}";
        if (held)
        {
            (await writer.Cache.SetAsync(key, "A", FrameHarness.Life, null, Ct)).Should().BeTrue();
        }

        rig.Log.Take();
        var ran = 0;

        var got = await reader.Layered.GetOrAddAsync<string>(key, _ => { ran++; return Task.FromResult<string?>("B"); }, FrameHarness.Life, null, Ct);
        var reads = Reads(rig);

        got.Should().Be(held ? "A" : "B");
        ran.Should().Be(held ? 0 : 1);
        reads.Should().Equal("GET");
    }

    [Fact]
    public async Task A_second_node_whose_clock_is_ahead_past_the_deadline_asks_the_server_and_keeps_the_value()
    {
        await using var rig = new FrameWriteRig(fixture);
        var clock = new ManualTimeProvider(rig.Manual.GetUtcNow() + FrameHarness.Passed);
        var (writer, reader) = await ClientNodesAsync(rig, clock);
        var cache = reader.Layered;
        CacheKey key = $"ga:{Guid.NewGuid():N}";
        (await writer.Cache.SetAsync(key, "A", FrameHarness.Life, null, Ct)).Should().BeTrue();
        rig.Log.Take();
        var ran = 0;
        Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref ran);
            return Task.FromResult<string?>("B");
        }

        (await cache.GetOrAddAsync<string>(key, Generate, FrameHarness.Life, null, Ct)).Should().Be("A");

        Reads(rig).Should().Equal("GET", "PTTL");
        ran.Should().Be(0, "the server says the key lives");

        clock.Advance(TimeSpan.FromMinutes(1));
        (await cache.GetOrAddAsync<string>(key, Generate, FrameHarness.Life, null, Ct)).Should().Be("A");
        Reads(rig).Should().BeEmpty("the local copy answers inside the key's remaining TTL");

        clock.Advance(FrameHarness.Life - TimeSpan.FromMinutes(1));
        (await cache.GetOrAddAsync<string>(key, Generate, FrameHarness.Life, null, Ct)).Should().Be("A");
        Reads(rig).Should().Equal(["GET", "PTTL"], "the local copy ended with the key's TTL");
        ran.Should().Be(0);
    }

    [Fact]
    public async Task A_node_whose_clock_is_far_behind_keeps_the_copy_no_longer_than_its_read_cap()
    {
        await using var rig = new FrameWriteRig(fixture);
        var cap = TimeSpan.FromHours(1);
        var ahead = TimeSpan.FromHours(10);
        var clock = new ManualTimeProvider(rig.Manual.GetUtcNow() - (ahead - FrameHarness.Life));
        var (writer, reader) = await ClientNodesAsync(rig, clock, o => o.LocalMaxExpiration = cap);
        var cache = reader.Layered;
        CacheKey key = $"gb:{Guid.NewGuid():N}";
        (await writer.Cache.SetAsync(key, "A", FrameHarness.Life, null, Ct)).Should().BeTrue();
        rig.Log.Take();

        var entry = await cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Expiration.Should().BeCloseTo(clock.GetUtcNow() + ahead, TimeSpan.FromSeconds(1), "the frame deadline on this node's clock");
        Reads(rig).Should().Equal("GET");
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        Reads(rig).Should().BeEmpty("the local copy answers");

        clock.Advance(cap - TimeSpan.FromSeconds(1));
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        Reads(rig).Should().BeEmpty("the local copy lasts until the read cap");

        clock.Advance(TimeSpan.FromSeconds(1));
        (await cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        Reads(rig).Should().Equal(["GET"], "the local copy ended at the read cap");
    }

    [Theory]
    [MemberData(nameof(BothScripts))]
    public async Task A_layered_cache_with_distributed_fail_safe_keeps_the_anchored_read(Scripts scripts)
    {
        await using var rig = new FrameWriteRig(fixture);
        if (scripts == Scripts.On)
        {
            Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and PEXPIRETIME.");
        }

        var (writer, reader) = await ClientNodesAsync(rig, new ManualTimeProvider(rig.Manual.GetUtcNow()), scripts: scripts);
        var policy = FrameWriteRig.Windowed();
        CacheKey key = $"gf:{Guid.NewGuid():N}";
        (await writer.Cache.SetAsync(key, "A", FrameHarness.Life, policy, Ct)).Should().BeTrue();
        rig.Log.Take();

        (await reader.Layered.GetAsync<string>(key, policy, Ct)).Should().Be("A");

        Reads(rig).Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c).Should().Equal(scripts == Scripts.On ? ["EVAL_RO"] : ["MULTI", "GET", "PTTL", "EXEC"]);
    }

    internal static CachePolicy RehydratePolicy(TimeSpan duration, double threshold) => new()
    {
        DistributedExpiration = duration,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions
        {
            Threshold = threshold,
            BaseCooldown = TimeSpan.FromSeconds(1),
            MaxCooldown = TimeSpan.FromMinutes(1),
            TimeoutFraction = 0.5,
            Name = "frame-test",
        },
    };

    /// <summary>Waits, bounded, until the node's telemetry holds the named event.</summary>
    internal static Task EventAsync(FrameHarness.LayeredNode node, string name) =>
        node.Telemetry.Signal.UntilAsync(() => node.Telemetry.Events.Any(e => e.Name == name), Ct).WaitAsync(TimeSpan.FromSeconds(30), Ct);

    internal static TheoryData<T, Scripts> Cross<T>(T[] values)
        where T : notnull
    {
        var data = new TheoryData<T, Scripts>();
        foreach (var value in values)
        {
            data.Add(value, Scripts.Off);
            data.Add(value, Scripts.On);
        }

        return data;
    }

    internal static async Task<Got> ReadAsync(ICache cache, Reading read, CacheKey key)
    {
        string? value;
        switch (read)
        {
            case Reading.Get:
                value = await cache.GetAsync<string>(key, null, Ct);
                return new Got(value is not null, value, false);
            case Reading.SpanGet:
                value = await SpanGetAsync(cache, key.Name);
                return new Got(value is not null, value, false);
            case Reading.BatchGet:
                value = (await cache.GetAsync<string>([key], null, Ct))[0].Value;
                return new Got(value is not null, value, false);
            case Reading.Entry:
                return Of(await cache.GetCacheEntryAsync<string>(key, null, Ct));
            case Reading.SpanEntry:
                return Of(await SpanEntryAsync(cache, key.Name));
            case Reading.BatchEntry:
                return Of((await cache.GetCacheEntriesAsync<string>([key], null, Ct))[0].Value);
            case Reading.Probe:
                var ran = false;
                value = await cache.GetOrAddAsync<string>(key, _ => { ran = true; return Task.FromResult<string?>("generated"); }, FrameHarness.Long, null, Ct);
                return new Got(!ran, ran ? null : value, ran);
            default:
                var batchRan = false;
                var result = await cache.GetOrAddAsync<string, int>([new(key, 1)], (states, _) => { batchRan = true; return Task.FromResult(states.Select(s => new KeyValuePair<int, string?>(s, "generated")).ToArray()); }, FrameHarness.Long, null, Ct);
                return new Got(!batchRan, batchRan ? null : result[0].Value, batchRan);
        }
    }

    /// <summary>The read after the step: a miss, with one anchored read before anything it writes.</summary>
    internal static async Task ShouldMissAsync(FrameHarness h, ICache cache, Reading read, CacheKey key)
    {
        h.ClearLog();
        var got = await ReadAsync(cache, read, key);
        var log = h.TakeLog();

        got.Found.Should().BeFalse("the key has 56 seconds left, inside the window");
        got.Generated.Should().Be(read is Reading.Probe or Reading.BatchProbe);
        // Today's read first; the anchored read follows only when that one cannot end the frame (Task 2.3, G3).
        FrameHarness.ReadSends(log).Should().BeInRange(1, 2, "the local entry was not a hit: {0}", string.Join(",", log));
    }

    // Two layered nodes over one Redis, both on the client clock: the writer on the rig's clock, the reader on its own.
    /// <summary>Two client-clock nodes. The tests write through the writer's Redis tier: a layered write also publishes an invalidation, which can reach the reader after it kept its local copy.</summary>
    private static async Task<(FrameWriteRig.Node Writer, FrameWriteRig.Node Reader)> ClientNodesAsync(FrameWriteRig rig, TimeProvider readerClock, Action<InMemoryRedisCacheOptions>? layered = null, Scripts scripts = Scripts.Off)
    {
        void Configure(RedisCacheOptions o)
        {
            o.FrameClock = FrameClock.Client;
            o.ReadScriptsEnabled = scripts == Scripts.On;
        }

        return (await rig.NodeAsync(Configure), await rig.NodeAsync(Configure, layered: layered, clock: readerClock));
    }

    /// <summary>The reads the rig's nodes sent since the last take; writes and the cache's own streams are left out.</summary>
    private static List<string> Reads(FrameWriteRig rig) =>
        [.. rig.Log.Take().Select(c => c.Command).Where(c => c is "GET" or "MGET" or "PTTL" or "MULTI" or "EXEC" or "EVAL_RO" or "EVALSHA_RO")];

    private static Got Of(ICacheEntry<string?> entry) => new(entry.Found, entry.Value, false, entry.Found ? entry.Expiration : null);

    private static ValueTask<string?> SpanGetAsync(ICache cache, string text)
    {
        var key = Handler(text);
        return cache.GetAsync<string>(ref key, null, Ct);
    }

    private static ValueTask<ICacheEntry<string?>> SpanEntryAsync(ICache cache, string text)
    {
        var key = Handler(text);
        return cache.GetCacheEntryAsync<string>(ref key, null, Ct);
    }

    private static CacheKeyHandler Handler(string text)
    {
        var handler = new CacheKeyHandler(text.Length, 0);
        handler.AppendLiteral(text);
        return handler;
    }

    private static async Task<string> GenerateOverAsync(FrameHarness h, RedisKey raw)
    {
        await h.StoreWindowedAsync(raw, "A");
        return "generated";
    }

    private sealed class CountingFactory : ICacheEntryFactory
    {
        private readonly CacheEntryFactory _inner = new();
        private int _created;

        public int Created => Volatile.Read(ref _created);

        public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
        {
            Interlocked.Increment(ref _created);
            return _inner.Create(value, expiration, properties);
        }
    }
}
