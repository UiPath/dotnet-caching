using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;
using static UiPath.Caching.Tests.Redis.AdoptedFrameClockIntegrationTests;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;
using Forwarder = UiPath.Caching.Tests.Redis.FrameHarness.Forwarder;
using LayeredNode = UiPath.Caching.Tests.Redis.FrameHarness.LayeredNode;

namespace UiPath.Caching.Tests.Redis;

// The forwarding tier is an ICache that forwards every call to a RedisCache and implements no interface of the library's
// own, so the library cannot tell what its entries came from. The rebuilding variant copies the value and the expiration
// of each entry into a new entry of CacheEntryFactory.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ForwardingTierIntegrationTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Passed = FrameHarness.Passed;
    private static readonly TimeSpan Left = FrameHarness.Left;

    public enum Lost
    {
        TryFill,
        SetIfChanged,
        GetOrAddFill,
        BatchFill,
        SwapForStored,
    }

    public enum RebuiltRead
    {
        Get,
        Entry,
        BatchGet,
        BatchProbe,
        PeerSetReread,
        RehydrateAdoption,
        OuterOverInner,
    }

    public static TheoryData<Lost, Scripts> AllLost => Cross(Enum.GetValues<Lost>());

    public static TheoryData<RebuiltRead, Scripts> AllRebuilt => Cross(Enum.GetValues<RebuiltRead>());

    public static TheoryData<Scripts> BothScripts => [Scripts.Off, Scripts.On];

    // MB3, KT4, LS1 to LS4
    [Theory]
    [MemberData(nameof(AllLost))]
    public async Task A_forwarding_tier_leaves_no_unbounded_copy_of_a_windowed_frame(Lost lost, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var node = h.Build(Forwarder.Wrap(h.Redis));
        var (key, raw) = await h.KeyAsync();

        var caller = await LoseAsync(h, node, lost, key, raw, windowed: true);

        if (lost != Lost.SwapForStored)
        {
            caller.Should().Be("A");
        }

        node.Holds(key).Should().BeFalse("no copy, and the generated value that was kept ahead of the write is gone");
        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, node.Cache, Reading.Get, key);
    }

    // Q14
    [Theory]
    [MemberData(nameof(BothScripts))]
    public async Task A_forwarding_tier_cannot_establish_an_observed_entrys_clock(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var node = h.Build(Forwarder.Wrap(h.Redis));
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");

        (await node.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("A");

        node.Holds(key).Should().BeFalse();
        h.ClearLog();
        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        h.TakeLog().Should().NotBeEmpty("the wrapper's clock is unknown");
        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, node.Cache, Reading.Get, key);
    }

    // KT4, AD3, OD36, OD38
    [Theory]
    [MemberData(nameof(AllLost))]
    public async Task A_forwarding_tier_pays_an_inner_read_for_every_read_of_a_plain_value(Lost lost, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var node = h.Build(Forwarder.Wrap(h.Redis));
        var own = h.Build(h.Redis);
        var (key, raw) = await h.KeyAsync();

        var caller = await LoseAsync(h, node, lost, key, raw, windowed: false);

        if (lost != Lost.SwapForStored)
        {
            caller.Should().Be("A");
        }

        node.Holds(key).Should().BeFalse();
        for (var i = 0; i < 3; i++)
        {
            h.ClearLog();
            (await node.Cache.GetAsync<string>(key, null, Ct)).Should().NotBeNull();
            FrameHarness.ReadSends(h.TakeLog()).Should().Be(1, "each read sends one entry read through the wrapper");
            node.Holds(key).Should().BeFalse();
        }

        // A value this node writes keeps its copy (DA9).
        var (written, _) = await h.KeyAsync();
        (await node.Cache.SetAsync(written, "w", FrameHarness.Long, Ct)).Should().BeTrue();
        h.ClearLog();
        (await node.Cache.GetAsync<string>(written, null, Ct)).Should().Be("w");
        h.TakeLog().Should().BeEmpty();

        // On a RedisCache tier the same call keeps the copy at once (KT1, AD2).
        var (ownKey, ownRaw) = await h.KeyAsync();
        await LoseAsync(h, own, lost, ownKey, ownRaw, windowed: false);
        own.Holds(ownKey).Should().BeTrue();
        for (var i = 0; i < 3; i++)
        {
            h.ClearLog();
            await own.Cache.GetAsync<string>(ownKey, null, Ct);
            h.TakeLog().Should().BeEmpty();
        }
    }

    // KT2, the nested control
    [Theory]
    [MemberData(nameof(BothScripts))]
    public async Task A_nested_layered_cache_answers_for_its_inner_tier(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var inner = h.Build(h.Redis);
        var outer = h.Build(inner.Cache);
        var (plainKey, plainRaw) = await h.KeyAsync();
        var (key, raw) = await h.KeyAsync();
        await h.StorePlainAsync(plainRaw, "P", TimeSpan.FromMinutes(30));
        await h.StoreWindowedAsync(raw, "A");

        outer.Cache.MetWindowedFrame.Should().BeFalse("no windowed frame has been read");
        (await outer.Cache.TryFillAsync(plainKey, "filler", FrameHarness.Long, null, Ct)).Outcome.Should().Be(FillOutcome.Existed);
        (await outer.Cache.SetIfChangedAsync(plainKey, "P", StringComparer.Ordinal, FrameHarness.Long, null, Ct)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        outer.Holds(plainKey).Should().BeFalse("the inner cache hands up no expiration");

        (await inner.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        inner.Cache.MetWindowedFrame.Should().BeTrue();
        outer.Cache.MetWindowedFrame.Should().BeTrue("the outer cache answers for its inner tier");
        (await outer.Cache.TryFillAsync(key, "filler", FrameHarness.Long, null, Ct)).Outcome.Should().Be(FillOutcome.Existed);
        (await outer.Cache.SetIfChangedAsync(key, "A", StringComparer.Ordinal, FrameHarness.Long, null, Ct)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        outer.Holds(key).Should().BeFalse();

        await inner.Cache.RemoveAsync<string>(key, Ct);
        await outer.Cache.RemoveAsync<string>(key, Ct);
        await h.StoreWindowedAsync(raw, "A");
        (await outer.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("A");
        inner.Entry(key).Should().BeAssignableTo<ObservedEntry>();
        outer.Entry(key).Should().BeAssignableTo<ObservedEntry>();
        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, outer.Cache, Reading.Get, key);

        // KeepsBounds follows the chain.
        outer.Cache.KeepsBounds.Should().BeTrue();
        (await outer.Cache.GetCacheEntryAsync<string>(plainKey, null, Ct)).Value.Should().Be("P");
        outer.Holds(plainKey).Should().BeTrue("a plain entry is adopted as today");
        var wrapped = h.Build(h.Build(Forwarder.Wrap(h.Redis)).Cache);
        wrapped.Cache.KeepsBounds.Should().BeFalse("the wrapper does not keep bounds");
        (await wrapped.Cache.GetCacheEntryAsync<string>(plainKey, null, Ct)).Value.Should().Be("P");
        wrapped.Holds(plainKey).Should().BeFalse();
    }

    // AD3, KT4: the entry rebuilt by the wrapper is not kept.
    [Theory]
    [MemberData(nameof(AllRebuilt))]
    public async Task A_rebuilt_entry_from_an_unknown_tier_is_not_kept(RebuiltRead read, Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var (key, raw) = await h.KeyAsync();
        await h.StoreWindowedAsync(raw, "A");
        var inner = h.Build(Forwarder.Wrap(h.Redis, rebuild: true), broadcast: read == RebuiltRead.PeerSetReread);
        var node = read == RebuiltRead.OuterOverInner ? h.Build(inner.Cache) : inner;
        string? value;
        switch (read)
        {
            case RebuiltRead.RehydrateAdoption:
                // A rehydrate adopts only through the snapshot read of a tier the library knows, which the wrapper is not: the run generates.
                // The generator makes nothing, so the run writes nothing, and the key keeps the frame the copy was due to be replaced by.
                await h.Db.KeyDeleteAsync(raw);
                var shortLife = RehydratePolicy(TimeSpan.FromSeconds(2), 0.9);
                var generated = 0;
                Task<string?> Nothing(CancellationToken _)
                {
                    Interlocked.Increment(ref generated);
                    return Task.FromResult<string?>(null);
                }

                (await node.Cache.GetOrAddAsync<string>(key, (Func<CancellationToken, Task<string?>>)(_ => Task.FromResult<string?>("G")), shortLife, Ct)).Should().Be("G");
                await h.StoreWindowedAsync(raw, "A");
                h.Time.Advance(TimeSpan.FromSeconds(1.9));
                (await node.Cache.GetOrAddAsync<string>(key, (Func<CancellationToken, Task<string?>>)Nothing, shortLife, Ct)).Should().Be("G", "the local copy answers");
                await EventAsync(node, "uipath.caching.rehydrate.succeeded");
                generated.Should().Be(1, "the wrapper offers no adoption read");
                node.Telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.adopted");
                node.Entry(key).Should().NotBeAssignableTo<ObservedEntry>("no entry came from a read of the frame");
                // The copy is gone after its life; the next read of the key goes through the wrapper and keeps nothing.
                h.Time.Advance(Passed);
                value = await node.Cache.GetAsync<string>(key, null, Ct);
                break;
            case RebuiltRead.Get:
                value = await node.Cache.GetAsync<string>(key, null, Ct);
                break;
            case RebuiltRead.Entry:
                value = (await node.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Value;
                break;
            case RebuiltRead.BatchGet:
                value = (await node.Cache.GetAsync<string>([key], null, Ct))[0].Value;
                break;
            case RebuiltRead.BatchProbe:
                value = (await node.Cache.GetOrAddAsync<string, int>([new(key, 1)], (states, _) => Task.FromResult(states.Select(s => new KeyValuePair<int, string?>(s, "generated")).ToArray()), FrameHarness.Long, null, Ct))[0].Value;
                break;
            case RebuiltRead.PeerSetReread:
                // The node holds the key because it wrote it; a peer's write makes it read the key again.
                await h.Db.KeyDeleteAsync(raw);
                (await node.Cache.SetAsync(key, "seed", FrameHarness.Long, Ct)).Should().BeTrue();
                node.Holds(key).Should().BeTrue();
                await h.StoreWindowedAsync(raw, "A");
                node.Deliver(node.PeerEvents.Create(KnownCacheProviderNames.InMemoryRedis, KnownEventTypes.CacheSet, new CacheEventData(key.Name)));
                await CachePeers.Reported(node.Cache, node.Telemetry, 1);
                node.Telemetry.Metrics.Should().ContainSingle(m => m.Name == "uipath.caching.peer_refresh.dropped" && m.Properties!["reason"] == "not_kept");
                value = "A";
                break;
            default:
                value = await node.Cache.GetAsync<string>(key, null, Ct);
                break;
        }

        value.Should().Be("A");
        node.Holds(key).Should().BeFalse("no entry that came from the read is kept");
        inner.Holds(key).Should().BeFalse();

        h.StepBackThenAdvance(Passed);
        await h.LeaveServerAsync(raw, Left);
        await ShouldMissAsync(h, node.Cache, Reading.Get, key);
    }

    /// <summary>One call that loses to the stored value; the value the caller got, which is the generated one only where a background write keeps it.</summary>
    private static async Task<string?> LoseAsync(FrameHarness h, LayeredNode node, Lost lost, CacheKey key, RedisKey raw, bool windowed)
    {
        var cache = node.Cache;
        Task StoreAsync() => windowed ? h.StoreWindowedAsync(raw, "A") : h.StorePlainAsync(raw, "A", TimeSpan.FromMinutes(30));

        if (lost is Lost.TryFill or Lost.SetIfChanged)
        {
            await StoreAsync();
        }
        else
        {
            await h.Db.KeyDeleteAsync(raw);
        }

        async Task<string?> Generate(CancellationToken _)
        {
            await StoreAsync();
            return "generated";
        }

        switch (lost)
        {
            case Lost.TryFill:
                var fill = await cache.TryFillAsync(key, "filler", FrameHarness.Long, null, Ct);
                fill.Outcome.Should().Be(FillOutcome.Existed);
                return fill.Existing;
            case Lost.SetIfChanged:
                var change = await cache.SetIfChangedAsync(key, "A", StringComparer.Ordinal, FrameHarness.Long, null, Ct);
                change.Outcome.Should().Be(ChangeOutcome.Unchanged);
                return change.Current;
            case Lost.GetOrAddFill:
                return await cache.GetOrAddAsync<string>(key, Generate, FrameHarness.Long, Ct);
            case Lost.BatchFill:
                var batch = await cache.GetOrAddAsync<string, int>([new(key, 1)], async (states, _) => [.. states.Select(s => new KeyValuePair<int, string?>(s, Generate(Ct).GetAwaiter().GetResult()))], FrameHarness.Long, null, Ct);
                return batch[0].Value;
            default:
                var kept = await cache.GetOrAddAsync<string>(key, Generate, FrameHarness.Long, new CachePolicy { BackgroundDistributedWrite = true }, Ct);
                await CachePeers.BackgroundSettled(cache);
                return kept;
        }
    }
}
