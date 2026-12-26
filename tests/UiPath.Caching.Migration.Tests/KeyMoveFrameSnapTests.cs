using System.Text;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests;

// A windowed frame is judged on a matched pair only, the value and the TTL of one transaction on the master, timed from its send.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveFrameSnapTests(RedisFixture fixture)
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(2);
    private static readonly bool[] PlainFirst = [false, true];
    private static readonly bool[] FramedFirst = [true, false];
    private static readonly Site[] SnapshotSites = [Site.ReplicaSnap, Site.SideSnapshot, Site.Batch];
    private static readonly int[] ClockSteps = [-10, 10, 0];

    // The roads that hand the router a found value: the read of a move that served the value, the library path, and the two fills that meet a stored value.
    public enum Road
    {
        ServedRead,
        LibraryRead,
        LibraryFill,
        MoveFill,
    }

    // The library cache of a routed fill that meets a stored value.
    public enum Library
    {
        Forwarded,
        LayeredBefore,
        LayeredAfter,
        RedisBefore,
    }

    // The snap of a key move client (on a replica first or on the master), the snapshot of the in-place side, and the batch read.
    public enum Site
    {
        ReplicaSnap,
        MasterSnap,
        SideSnapshot,
        Batch,
    }

    public static TheoryData<Site> Sites => [Site.ReplicaSnap, Site.SideSnapshot, Site.Batch];

    public static TheoryData<Site> SingleKeySites => [Site.ReplicaSnap, Site.MasterSnap, Site.SideSnapshot];

    public static TheoryData<Road, bool> RoadsAndFrames => [.. from road in Enum.GetValues<Road>() from framed in FramedFirst select (road, framed)];

    public static TheoryData<bool, bool> AskedAndChanged => [.. from asked in PlainFirst from change in PlainFirst select (asked, change)];

    public static TheoryData<Site, int> SitesAndSteps => [.. from site in SnapshotSites from step in ClockSteps select (site, step)];

    public static TheoryData<Site, bool> SitesAndValues => [.. from site in SnapshotSites from framed in PlainFirst select (site, framed)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(30, 600)]
    [InlineData(59, 3_599)]
    public async Task A_batch_read_never_pairs_a_frame_with_a_later_ttl(int keyTtlSeconds, int expiresInSeconds)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();
        await PrepareAsync(kit);
        await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("old", now.AddSeconds(expiresInSeconds), Window), TimeSpan.FromSeconds(keyTtlSeconds));
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadLife)
            {
                await kit.Db.StringSetAsync(kit.N("k"), "new", TimeSpan.FromMinutes(10));
            }
        };

        var read = (await kit.Client.ReadManyAsync(["k"], Ct))["k"];

        read.Value.Should().NotBe(new Item("old"));
        if (read.Kind == ReadOutcome.Found)
        {
            read.Value.Should().Be(new Item("new"));
            read.Expiration!.Value.Should().BeCloseTo(now.AddMinutes(10), Slack);
        }
        else
        {
            read.Kind.Should().Be(ReadOutcome.Absent);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_read_rewritten_before_the_second_read_is_judged_by_the_second_read(bool toExpiredFrame)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();
        await PrepareAsync(kit);
        await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("old", now.AddMinutes(10), Window), TimeSpan.FromMinutes(11));
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadFrameAgain)
            {
                await (toExpiredFrame
                    ? kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("expired", now.AddMinutes(10), Window), TimeSpan.FromSeconds(30))
                    : kit.Db.StringSetAsync(kit.N("k"), "new", TimeSpan.FromMinutes(5)));
            }
        };

        var read = (await kit.Client.ReadManyAsync(["k"], Ct))["k"];

        kit.Schedule.Steps.Should().Contain(SchedulePointStep.ReadFrameAgain);
        if (toExpiredFrame)
        {
            read.Kind.Should().Be(ReadOutcome.Absent);
        }
        else
        {
            read.Value.Should().Be(new Item("new"));
            read.Expiration!.Value.Should().BeCloseTo(now.AddMinutes(5), Slack);
        }
    }

    [Theory]
    [MemberData(nameof(SingleKeySites))]
    public async Task A_single_key_snap_never_pairs_a_frame_with_an_earlier_ttl(Site site)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        var now = kit.Clock.GetUtcNow();
        var expired = FramedItemCache.Windowed("expired", now.AddMinutes(10), Window);
        var fresh = FramedItemCache.Windowed("fresh", now.AddMinutes(10), Window);
        var key = KeyOf(kit, site);

        foreach (var (stored, storedTtl, answered, answeredTtl) in new[] { (fresh, TimeSpan.FromMinutes(11), expired, TimeSpan.FromSeconds(30)), (expired, TimeSpan.FromSeconds(30), fresh, TimeSpan.FromMinutes(11)) })
        {
            await kit.Db.StringSetAsync(key, stored, storedTtl);
            spy!.PairedRead = k => k == key ? new RedisValueWithExpiry(answered, answeredTtl) : null;

            var snap = await SnapAsync(kit, site);

            snap.Atomic.Should().BeTrue();
            snap.Bytes.Should().Equal(stored, "the snap is the transaction's");
            snap.TtlMs.Should().BeCloseTo((long)storedTtl.TotalMilliseconds, 2_000);
        }
    }

    [Theory]
    [MemberData(nameof(Sites))]
    public async Task A_windowed_frame_is_read_again_in_one_transaction_on_the_master(Site site)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        var now = kit.Clock.GetUtcNow();
        await PrepareAsync(kit, "k", "j");
        foreach (var key in new[] { "k", "j" })
        {
            await kit.Db.StringSetAsync(site == Site.SideSnapshot ? kit.L(key) : kit.N(key), FramedItemCache.Windowed(key, now.AddMinutes(10), Window), TimeSpan.FromMinutes(11));
        }

        spy!.Clear();
        if (site == Site.Batch)
        {
            await kit.Client.ReadManyAsync(["k", "j"], Ct);
        }
        else
        {
            await SnapAsync(kit, site);
        }

        var transaction = new[] { "MULTI", "GET DemandMaster", "PTTL DemandMaster", "EXEC DemandMaster" };
        var log = spy.Log.Where(c => c is not "MGET PreferReplica" and not "MGET DemandMaster").ToList();
        if (site == Site.Batch)
        {
            spy.Log.Should().Contain(c => c.StartsWith("MGET", StringComparison.Ordinal));
            log.Should().Equal([.. transaction, .. transaction], "one transaction per key, and no PTTL of the batch for a framed hit");
        }
        else
        {
            log.Should().Equal([site == Site.ReplicaSnap ? "PTTL+GET PreferReplica" : "PTTL+GET DemandMaster", .. transaction]);
        }
    }

    [Theory]
    [MemberData(nameof(SingleKeySites))]
    public async Task A_fractional_millisecond_of_the_reply_wait_is_counted_whole(Site site)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        spy!.TransactionTtl = TimeSpan.FromSeconds(70);
        spy.AtExecReply = () => kit.Time.Manual.Advance(TimeSpan.FromTicks(50_004_000));
        await PrepareAsync(kit);
        await kit.Db.StringSetAsync(KeyOf(kit, site), FramedItemCache.Windowed("v", kit.Clock.GetUtcNow().AddHours(1), Window), TimeSpan.FromSeconds(70));

        var snap = await SnapAsync(kit, site);

        snap.TtlMs.Should().Be(64_999, "70,000 ms less a reply wait of 5,000.4 ms floors to 64,999 and never rounds up");
    }

    [Theory]
    [MemberData(nameof(Sites))]
    public async Task The_second_read_takes_its_time_before_it_sends(Site site)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        spy!.AtExecReply = () => kit.Time.Manual.Advance(TimeSpan.FromSeconds(5));
        await PrepareAsync(kit);

        foreach (var ttl in new[] { 61, 70 })
        {
            var sent = kit.Clock.GetUtcNow();
            var read = await JudgedReadAsync(kit, site, FramedItemCache.Windowed("v", sent.AddHours(1), Window), TimeSpan.FromSeconds(ttl));

            if (ttl == 61)
            {
                read.Kind.Should().Be(ReadOutcome.Absent, "61 s less the 5 s of the reply is inside the window");
            }
            else
            {
                read.Value.Should().Be(new Item("v"));
                read.Expiration!.Value.Should().BeCloseTo(sent.AddSeconds(10), Slack);
                read.Expiration.Value.Should().BeOnOrBefore(sent.AddSeconds(10));
            }
        }
    }

    [Theory]
    [MemberData(nameof(SitesAndSteps))]
    public async Task A_step_of_the_UTC_clock_during_the_second_read_never_extends_a_moved_life(Site site, int stepSeconds)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        spy!.AtExecReply = () =>
        {
            kit.Time.Manual.Advance(TimeSpan.FromSeconds(5));
            kit.Time.Manual.StepUtc(TimeSpan.FromSeconds(stepSeconds));
        };
        await PrepareAsync(kit);

        foreach (var ttl in new[] { 61, 70 })
        {
            var expiration = kit.Clock.GetUtcNow().AddHours(1);
            var read = await JudgedReadAsync(kit, site, FramedItemCache.Windowed("v", expiration, Window), TimeSpan.FromSeconds(ttl));
            var judged = kit.Clock.GetUtcNow();

            if (ttl == 61)
            {
                read.Kind.Should().Be(ReadOutcome.Absent);
            }
            else
            {
                read.Value.Should().Be(new Item("v"));
                read.Expiration!.Value.Should().BeCloseTo(judged.AddSeconds(5), Slack, "the life is 5 s from the snap's At, whatever the UTC clock did");
                read.Expiration.Value.Should().BeOnOrBefore(judged.AddSeconds(5));
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_second_snap_whose_key_ended_before_the_reply_is_absent(bool replacedByPlain)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        spy!.AtExecReply = () => kit.Time.Manual.Advance(TimeSpan.FromSeconds(5));
        var now = kit.Clock.GetUtcNow();
        var frame = FramedItemCache.Windowed("v", now.AddHours(1), Window);
        await kit.Db.StringSetAsync(kit.N("k"), replacedByPlain ? "plain"u8.ToArray() : frame, TimeSpan.FromSeconds(4));
        spy.PairedRead = _ => new RedisValueWithExpiry(frame, TimeSpan.FromMinutes(5));

        var snap = await SnapAsync(kit, Site.MasterSnap);

        snap.Kind.Should().Be(ReadOutcome.Absent, "the read shows no life left once the reply's wait is taken off");
        snap.Atomic.Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(SitesAndValues))]
    public async Task A_plain_value_and_a_frame_without_a_window_are_not_read_again(Site site, bool framed)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        await PrepareAsync(kit);
        var stored = framed ? FramedItemCache.Validated("v") : "v"u8.ToArray();
        await kit.Db.StringSetAsync(KeyOf(kit, site), stored, TimeSpan.FromMinutes(10));

        spy!.Clear();
        var read = site == Site.Batch ? (await kit.Client.ReadManyAsync(["k"], Ct))["k"] : KeyPromotion<Item>.Interpret(await SnapAsync(kit, site), FramedItemCache.Codec());

        read.Value.Should().Be(new Item("v"));
        spy.Log.Should().NotContain("MULTI");
        spy.Log.Should().Equal(site == Site.Batch ? ["MGET PreferReplica", "PTTL PreferReplica"] : [site == Site.ReplicaSnap ? "PTTL+GET PreferReplica" : "PTTL+GET DemandMaster"]);
    }

    [Theory]
    [InlineData("forward", false)]
    [InlineData("forward", true)]
    [InlineData("reverse", false)]
    [InlineData("reverse", true)]
    [InlineData("batch", false)]
    [InlineData("batch", true)]
    public async Task A_promoted_frame_carries_the_life_of_the_value_that_was_read(string path, bool thenC)
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        var writer = kit.Clock.GetUtcNow().AddHours(1);
        var b = FramedItemCache.Windowed("B", writer.AddSeconds(1), Window);
        var c = FramedItemCache.Windowed("C", writer.AddSeconds(600), Window);
        var reverse = path != "forward";
        var source = reverse ? kit.N("k") : kit.L("k");
        var target = reverse ? kit.L("k") : kit.N("k");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: reverse ? "rev" : "fwd");

        // A had 660 s left; B landed between the PTTL and the GET of the paired read, and C, when there, after it.
        await kit.Db.StringSetAsync(source, thenC ? c : b, thenC ? TimeSpan.FromSeconds(660) : TimeSpan.FromSeconds(61));
        spy!.PairedRead = k => k == source ? new RedisValueWithExpiry(b, TimeSpan.FromSeconds(660)) : null;

        _ = path == "batch" ? (await kit.Client.ReadManyAsync(["k"], Ct))["k"] : await kit.Client.ReadAsync("k", Ct);

        var held = (byte[]?)await kit.Db.StringGetAsync(target);
        var left = await kit.Db.KeyTimeToLiveAsync(target);
        if (held is not null)
        {
            var name = Encoding.UTF8.GetString(held);
            name.Should().BeOneOf("B", "C");
            left!.Value.Should().BeLessThanOrEqualTo(name == "B" ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(600));
        }
    }

    [Fact]
    public void Interpret_refuses_a_windowed_frame_in_a_snap_that_is_not_atomic()
    {
        var at = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var snap = new KeyMoveSnap(ReadOutcome.Found, FramedItemCache.Windowed("v", at.AddHours(1), Window), 70_000, at);

        KeyPromotion<Item>.Interpret(snap, FramedItemCache.Codec()).Kind.Should().Be(ReadOutcome.Unavailable);
        KeyPromotion<Item>.Interpret(snap with { Atomic = true }, FramedItemCache.Codec()).Should().Be(new PathRead<Item>(ReadOutcome.Found, new Item("v"), at.AddSeconds(10), Uncached: true));
        KeyPromotion<Item>.Interpret(snap with { Bytes = FramedItemCache.Validated("v") }, FramedItemCache.Codec()).Kind.Should().Be(ReadOutcome.Found, "a frame without a window keeps today's pair");
    }

    [Fact]
    public async Task A_failed_second_read_makes_the_key_unavailable_and_an_absent_key_absent()
    {
        FrameReadDatabase? spy = null;
        await using var kit = await CreateAsync(db => FrameReadDatabase.Over(db, out spy));
        var now = kit.Clock.GetUtcNow();
        await PrepareAsync(kit, "failed", "gone", "kept");
        foreach (var key in new[] { "failed", "gone", "kept" })
        {
            await kit.Db.StringSetAsync(kit.N(key), FramedItemCache.Windowed(key, now.AddMinutes(10), Window), TimeSpan.FromMinutes(11));
        }

        spy!.FailExec = k => k == (RedisKey)kit.N("failed");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadFrameAgain)
            {
                await kit.Db.KeyDeleteAsync(kit.N("gone"));
            }
        };

        var read = await kit.Client.ReadManyAsync(["failed", "gone", "kept"], Ct);

        read["failed"].Kind.Should().Be(ReadOutcome.Unavailable);
        read["gone"].Kind.Should().Be(ReadOutcome.Absent);
        read["kept"].Value.Should().Be(new Item("kept"));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task The_router_TTL_commands_answer_from_the_key_while_a_move_is_on(bool sourceSide, bool windowed)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();
        await PrepareAsync(kit);
        var stored = windowed ? FramedItemCache.Windowed("v", now.AddMinutes(1), TimeSpan.FromHours(1)) : "v"u8.ToArray();
        var physical = windowed ? TimeSpan.FromMinutes(61) : TimeSpan.FromMinutes(10);
        await kit.Db.StringSetAsync(sourceSide ? kit.L("k") : kit.N("k"), stored, physical);

        var ttl = await kit.Client.TimeToLiveAsync("k", Ct);
        var expires = await kit.Client.ExpireTimeAsync("k", Ct);

        // The documented limit: a windowed frame answers its physical life, window included, as PTTL does on the library path.
        ttl!.Value.Should().BeCloseTo(physical, TimeSpan.FromSeconds(5));
        expires!.Value.Should().BeCloseTo(now + physical, TimeSpan.FromSeconds(5));
    }

    [Theory]
    [MemberData(nameof(RoadsAndFrames))]
    public async Task The_router_keeps_no_local_copy_of_a_value_from_a_windowed_frame(Road road, bool framed)
    {
        var (node, replace, rig) = await RoadAsync(road, framed);
        await using var _ = rig;
        await using var __ = node;

        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("v"));
        await replace();

        // A frame leaves no copy, so the next call reads the key again; a plain value is kept as before.
        node.IsLocal("k").Should().Be(!framed);
        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item(framed ? "w" : "v"));
    }

    [Theory]
    [InlineData(Library.Forwarded)]
    [InlineData(Library.LayeredBefore)]
    [InlineData(Library.LayeredAfter)]
    [InlineData(Library.RedisBefore)]
    public async Task The_router_keeps_no_stored_value_from_a_cache_it_cannot_ask(Library library)
    {
        await using var rig = await FrameLibraryRig.CreateAsync(fixture);
        ICache cache = library switch
        {
            Library.Forwarded => ForwardingCache.Over(rig.Redis),
            Library.RedisBefore => rig.Redis,
            _ => rig.Layered,
        };
        if (library == Library.LayeredAfter)
        {
            await MeetFrameAsync(rig, cache);
        }

        FrameTiers.MayHaveMet(cache).Should().Be(library is Library.Forwarded or Library.LayeredAfter);
        await using var node = TestNode.Create(new FakeBus(), rig.Clock, [], "frs" + rig.Prefix, library: rig.Path(cache));

        var served = await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await rig.StorePlainAsync("k", "stored", TimeSpan.FromMinutes(10));
                return new Item("mine");
            },
            default,
            Ct);

        served.Should().Be(new Item("stored"));
        node.IsLocal("k").Should().Be(library is Library.LayeredBefore or Library.RedisBefore);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_router_keeps_no_read_from_a_cache_that_does_not_keep_bounds(bool framed)
    {
        await using var rig = await FrameLibraryRig.CreateAsync(fixture);
        var wrapper = ForwardingCache.Over(rig.Redis, rebuild: true);
        await using var node = TestNode.Create(new FakeBus(), rig.Clock, [], "frs" + rig.Prefix, library: rig.Path(wrapper));
        if (framed)
        {
            // The key has minutes more than the window, so the frame stays fresh however long the reads take on the server's clock.
            await rig.StoreFrameAsync("k", "v", TimeSpan.FromHours(1), Window + TimeSpan.FromMinutes(10));
        }
        else
        {
            await rig.StorePlainAsync("k", "v", Window + TimeSpan.FromSeconds(1));
        }

        (await rig.Path(wrapper).ReadAsync("k", Ct)).Uncached.Should().BeTrue("the library cannot tell the rebuilt entry from a plain one");
        var reads = wrapper.Count(nameof(IMigrationCache.ReadSnapshotAsync));

        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("v"));
        node.IsLocal("k").Should().BeFalse();
        await node.Cache.TryGetAsync("k", Ct);
        wrapper.Count(nameof(IMigrationCache.ReadSnapshotAsync)).Should().Be(reads + 2, "every routed read asks the library cache");

        if (framed)
        {
            // The wall clock steps back and 5 s pass; on the server, whose clock did not step, the key now has less than the window left.
            rig.Clock.StepUtc(TimeSpan.FromSeconds(-10));
            rig.Clock.Advance(TimeSpan.FromSeconds(5));
            await rig.ExpireAsync("k", Window - TimeSpan.FromSeconds(4));
            (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
        }

        // Control: a cache that keeps bounds leaves a plain value in the router's tier.
        await using var kept = TestNode.Create(new FakeBus(), rig.Clock, [], "frc" + rig.Prefix, library: rig.Path(rig.Redis));
        await rig.StorePlainAsync("c", "v", TimeSpan.FromMinutes(10));
        await kept.Cache.TryGetAsync("c", Ct);
        kept.IsLocal("c").Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(AskedAndChanged))]
    public async Task A_library_cache_with_no_shared_tier_flags_a_value_from_a_shared_store(bool asked, bool change)
    {
        await using var rig = await FrameLibraryRig.CreateAsync(fixture, clock => new OneStore(new MemoryCacheFactory(clock, NullLoggerFactory.Instance)));
        var reader = rig.Layered;
        var library = rig.InMemory;
        await using var node = TestNode.Create(new FakeBus(), rig.Clock, [], "frs" + rig.Prefix, library: rig.Path(library));
        await rig.StoreFrameAsync("k", "v", TimeSpan.FromHours(1), Window + TimeSpan.FromMinutes(10));
        var key = CacheKey.Verbatim(rig.RedisKey("k"));
        if (asked)
        {
            FrameTiers.MayHaveMet(library).Should().BeFalse("nothing has landed in the shared store yet");
        }

        if (change)
        {
            await reader.GetAsync<Item>(key, null, Ct);

            var result = await ((ICache<Item>)node.Cache).SetIfChangedAsync("k", new Item("v"), EqualityComparer<Item>.Default, TimeSpan.FromMinutes(5), Ct);

            result.Outcome.Should().Be(ChangeOutcome.Unchanged);
            node.IsLocal("k").Should().BeFalse();
            FrameTiers.MayHaveMet(library).Should().BeTrue();
            return;
        }

        // The first cache reads the frame between the router's miss and its fill, so the observed entry lands in the shared store.
        var served = await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await reader.GetAsync<Item>(key, null, Ct);
                return new Item("mine");
            },
            default,
            Ct);

        served.Should().Be(new Item("v"));
        node.IsLocal("k").Should().BeFalse();
        FrameTiers.MayHaveMet(library).Should().BeTrue();

        // The monotonic clock passes the fresh bound: the library cache refuses the entry, and the read misses.
        rig.Clock.Advance(TimeSpan.FromMinutes(10) + TimeSpan.FromSeconds(1));
        (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
    }

    private static async Task MeetFrameAsync(FrameLibraryRig rig, ICache cache)
    {
        await rig.StoreFrameAsync("w", "w", TimeSpan.FromHours(1), TimeSpan.FromHours(1) + Window);
        var key = CacheKey.Verbatim(rig.RedisKey("w"));
        await cache.GetAsync<Item>(key, null, Ct);
        (await cache.TryFillAsync<Item>(key, new Item("x"), DateTimeOffset.MaxValue, null, Ct)).Outcome.Should().Be(FillOutcome.Existed);
    }

    private static async Task PrepareAsync(KeyMoveKit kit, params string[] keys)
    {
        await kit.PrepareAsync(keys is [] ? ["k"] : keys);
        await kit.SetStateAsync("S3");
    }

    private static string KeyOf(KeyMoveKit kit, Site site) => site == Site.SideSnapshot ? kit.L("k") : kit.N("k");

    private static ValueTask<KeyMoveSnap> SnapAsync(KeyMoveKit kit, Site site) => site switch
    {
        Site.SideSnapshot => new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.L, FramedItemCache.Codec(), null, kit.Clock).SnapshotAsync("k", Ct),
        _ => new KeyPromotion<Item>(kit.Client.Parts, new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.L, FramedItemCache.Codec(), null, kit.Clock))
            .SnapAsync(kit.N("k"), replica: site == Site.ReplicaSnap, SchedulePointStep.ReadDestination, Ct),
    };

    // The read of each site as its caller judges it: the batch answer, or the interpreted snap.
    private static async Task<PathRead<Item>> JudgedReadAsync(KeyMoveKit kit, Site site, byte[] stored, TimeSpan ttl)
    {
        await kit.Db.StringSetAsync(KeyOf(kit, site), stored, ttl);
        return site == Site.Batch
            ? (await kit.Client.ReadManyAsync(["k"], Ct))["k"]
            : KeyPromotion<Item>.Interpret(await SnapAsync(kit, site), FramedItemCache.Codec());
    }

    // A routed node over the road, the call that replaces what the key holds, and what to dispose.
    private async Task<(TestNode Node, Func<Task> Replace, IAsyncDisposable Dispose)> RoadAsync(Road road, bool framed)
    {
        if (road is Road.LibraryRead or Road.LibraryFill)
        {
            var rig = await FrameLibraryRig.CreateAsync(fixture);
            var node = TestNode.Create(new FakeBus(), rig.Clock, [], "frs" + rig.Prefix, library: rig.Path(rig.Redis));
            Task Store(string name) => framed ? rig.StoreFrameAsync("k", name, TimeSpan.FromHours(1), TimeSpan.FromMinutes(61)) : rig.StorePlainAsync("k", name, TimeSpan.FromMinutes(61));
            if (road == Road.LibraryRead)
            {
                await Store("v");
            }
            else
            {
                await node.Cache.GetOrAddAsync(
                    "k",
                    async _ =>
                    {
                        await Store("v");
                        return new Item("mine");
                    },
                    default,
                    Ct);
            }

            return (node, () => Store("w"), rig);
        }

        var kit = await CreateAsync();
        await PrepareAsync(kit);
        var now = kit.Clock.GetUtcNow();
        var key = road == Road.ServedRead ? kit.L("k") : kit.N("k");
        var routed = TestNode.Create(new FakeBus(), kit.Time.Manual, [], "frs" + kit.Unique, library: kit.Client);
        Task Put(string name) => kit.Db.StringSetAsync(key, framed ? FramedItemCache.Windowed(name, now.AddHours(1), Window) : Encoding.UTF8.GetBytes(name), TimeSpan.FromMinutes(61));
        if (road == Road.MoveFill)
        {
            await routed.Cache.GetOrAddAsync(
                "k",
                async _ =>
                {
                    await Put("v");
                    return new Item("mine");
                },
                default,
                Ct);
        }
        else
        {
            await Put("v");
        }

        // A promoted value lands plain on the native key.
        return (routed, () => kit.Db.StringSetAsync(kit.N("k"), "w"u8.ToArray(), TimeSpan.FromMinutes(5)), kit);
    }

    private Task<KeyMoveKit> CreateAsync(Func<IDatabase, IDatabase>? interceptDb = null) =>
        KeyMoveKit.CreateAsync(fixture, inPlace: FramedItemCache.Codec(), standard: FramedItemCache.Codec(), interceptDb: interceptDb);

    // Every layered cache that asks for a memory cache gets the same one.
    private sealed class OneStore(IMemoryCacheFactory inner) : IMemoryCacheFactory
    {
        private IMemoryCache? _cache;

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => _cache ??= inner.Get(memoryOptions);
    }
}
