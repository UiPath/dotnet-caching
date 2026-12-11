using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NSubstitute;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>A string cache and a hash cache that get one store meet under one key: the hash cache takes no observed entry, fresh or not, and keeps none that its inner tier hands up.</summary>
public class ObservedEntryHashTests
{
    private const string Key = "k";

    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(120);
    private static readonly TimeSpan Far = TimeSpan.FromHours(2);
    private static readonly CachePolicy Local = new() { LocalExpiration = TimeSpan.FromHours(1) };
    private static readonly CachePolicy Locked = new() { LocalExpiration = TimeSpan.FromHours(1), Lock = new LockProfile { DistributedLockEnabled = true } };
    private static readonly HashCacheEntryOptions Merge = new(SetOption: HashCacheSetOption.HashReplace);

    public enum HashCall
    {
        GetItem,
        Get,
        GetFields,
        Entry,
        Contains,
        TimeToLive,
        ExpireTime,
        Metadata,
        GetOrAddBeforeTheKey,
        GetOrAddUnderTheKey,
    }

    public enum Replaced
    {
        ItemByKey,
        ItemBySpan,
        Entry,
        TimeToLive,
    }

    public enum Site
    {
        Read,
        RereadAfterAPeersEvent,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<HashCall, bool, int> Calls()
    {
        var data = new TheoryData<HashCall, bool, int>();
        foreach (var call in Enum.GetValues<HashCall>())
        {
            foreach (var span in call is HashCall.GetOrAddBeforeTheKey or HashCall.GetOrAddUnderTheKey ? new[] { false } : new[] { false, true })
            {
                foreach (var moment in new[] { 59_000, 60_000, 65_000 })
                {
                    data.Add(call, span, moment);
                }
            }
        }

        return data;
    }

    public static TheoryData<HashCall, bool> ControlCalls()
    {
        var data = new TheoryData<HashCall, bool>();
        foreach (var call in Enum.GetValues<HashCall>())
        {
            foreach (var span in call is HashCall.GetOrAddBeforeTheKey or HashCall.GetOrAddUnderTheKey ? new[] { false } : new[] { false, true })
            {
                data.Add(call, span);
            }
        }

        return data;
    }

    public static TheoryData<HashCall, bool> LocalCalls()
    {
        var data = new TheoryData<HashCall, bool>();
        foreach (var call in Enum.GetValues<HashCall>())
        {
            foreach (var before in new[] { true, false })
            {
                data.Add(call, before);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Calls))]
    public async Task A_hash_cache_never_answers_from_an_observed_entry_in_a_shared_store(HashCall call, bool span, int momentMs)
    {
        var underTheKey = call == HashCall.GetOrAddUnderTheKey;
        // The adoption keeps no metadata, so the metadata rows and the second probe write the entry into a plain store.
        var plainStore = underTheKey || call == HashCall.Metadata;
        using var harness = new Harness(clock => plainStore ? new PlainMemoryCacheFactory() : span ? new OpenMemoryCacheFactory(clock) : new LoggedMemoryCacheFactory(clock));
        var held = await harness.HoldObservedAsync(Fresh, Window, Far);
        harness.Time.Advance(TimeSpan.FromMilliseconds(momentMs));
        if (underTheKey)
        {
            ((PlainMemoryCacheFactory)harness.Memory).Store.HideFor(1);
        }

        var before = harness.HashTier.Total;
        var generated = 0;
        var fromTheEntry = await AnswersFromTheEntryAsync(harness.HashCache, call, span, () => generated++);

        fromTheEntry.Should().BeFalse();
        harness.HashTier.Total.Should().BeGreaterThan(before, "each call asks the inner tier");
        var present = harness.Store.TryGetValue(Key, out var stored);
        if (call is HashCall.GetOrAddBeforeTheKey or HashCall.GetOrAddUnderTheKey)
        {
            present.Should().BeTrue();
            generated.Should().Be(1);
            stored.Should().NotBeSameAs(held, "the generator's hash is stored over the key, as after an eviction");
            stored.Should().NotBeAssignableTo<ObservedEntry>();
        }
        else if (momentMs < Fresh.TotalMilliseconds)
        {
            present.Should().BeTrue();
            stored.Should().BeSameAs(held, "a read, an inspection command and a probe store nothing");
        }

        switch (harness.Memory)
        {
            case PlainMemoryCacheFactory plain:
                plain.Store.Removed.Should().BeEmpty();
                break;
            case LoggedMemoryCacheFactory logged:
                logged.Evictions.Should().NotContain(e => e.Reason == EvictionReason.Removed);
                break;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_SetMetadataAsync_publishes_the_expiration_the_inner_tier_answers_not_an_observed_entrys(bool observedHeld)
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new Harness(_ => plain);
        var innerExpiration = harness.Clock.GetUtcNow() + TimeSpan.FromMinutes(7);
        var (inner, tier) = TierDouble.Make<IHashCache, ExpiringHashTier>();
        tier.Expiration = innerExpiration;
        var events = new List<ICacheEvent>();
        using var cache = CapturingHashCache(inner, plain, harness.Clock, events);
        var held = await harness.HoldObservedAsync(Fresh, Window, Far);
        if (!observedHeld)
        {
            // The control: an ordinary entry under the key, whose expiration the publication keeps.
            held = new CacheEntryFactory().Create<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "A-f" }, harness.Clock.GetUtcNow() + Far);
            plain.Store.Put(Key, held);
        }

        (await cache.SetMetadataAsync<string>(Key, new Dictionary<string, string?> { ["m"] = "1" }, Ct)).Should().BeTrue("the inner tier accepts the metadata");

        tier.Count(nameof(IHashCache.SetMetadataAsync)).Should().Be(1);
        var published = events.Where(e => e.Data?.Properties?.ContainsKey(KnownFieldNames.ExpirationKey) == true).Should().ContainSingle().Which;
        var expiration = (DateTimeOffset)published.Data!.Properties![KnownFieldNames.ExpirationKey]!;
        if (observedHeld)
        {
            tier.Count(nameof(IHashCache.ExpireTimeAsync)).Should().Be(1, "the observed entry is not read for its expiration");
            expiration.Should().Be(innerExpiration, "the inner tier's expiration, not A's");
        }
        else
        {
            tier.Count(nameof(IHashCache.ExpireTimeAsync)).Should().Be(0);
            expiration.Should().Be(((ICacheEntry)held!).Expiration, "an ordinary entry keeps its own");
        }
    }

    [Theory]
    [InlineData(Replaced.ItemByKey)]
    [InlineData(Replaced.ItemBySpan)]
    [InlineData(Replaced.Entry)]
    [InlineData(Replaced.TimeToLive)]
    public async Task A_hash_cache_refuses_a_replaced_observed_entry_and_leaves_the_newer_one(Replaced lookup)
    {
        using var harness = new Harness(clock => lookup == Replaced.ItemBySpan ? new OpenMemoryCacheFactory(clock) : new LoggedMemoryCacheFactory(clock));
        await harness.HoldObservedAsync(TimeSpan.FromSeconds(1), Window, TimeSpan.FromSeconds(1));
        harness.Time.StepUtc(TimeSpan.FromSeconds(-10));
        harness.Time.Advance(TimeSpan.FromSeconds(5));

        harness.Clock.Hold();
        var read = Task.Run(async () => await ReadAsync(harness.HashCache, lookup), Ct);
        await Task.WhenAny(harness.Clock.Entered, read);
        harness.Clock.Entered.IsCompleted.Should().BeTrue("the bound is a token whose check reads the clock inside the lookup");
        var newer = new CacheEntryFactory().Create<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "B-f" }, harness.Clock.GetUtcNow() + Far);
        harness.Store.Set(Key, newer);
        var before = harness.HashTier.Total;
        harness.Clock.Let();
        var answer = await read;

        switch (lookup)
        {
            case Replaced.ItemByKey or Replaced.Entry:
                answer.Should().Be("B-f");
                harness.HashTier.Total.Should().Be(before, "the second look finds B and sends nothing");
                break;
            case Replaced.ItemBySpan:
                answer.Should().NotBe("A-f");
                break;
            default:
                answer.Should().BeNull();
                harness.HashTier.Total.Should().Be(before + 1, "a call that looks once asks the inner tier");
                break;
        }

        harness.Store.TryGetValue(Key, out var stored).Should().BeTrue();
        stored.Should().BeSameAs(newer);
        if (lookup != Replaced.ItemBySpan)
        {
            var memory = (LoggedMemoryCacheFactory)harness.Memory;
            await memory.Changes.WaitUntil(() => memory.Evictions.Count >= 1).WaitAsync(TimeSpan.FromSeconds(30), Ct);
            memory.Evictions.Where(e => Text(e.Value) == "A-f").Should().ContainSingle().Which.Reason.Should().Be(EvictionReason.Replaced);
            memory.Evictions.Where(e => Text(e.Value) == "B-f").Should().BeEmpty();
        }
    }

    [Theory]
    [MemberData(nameof(LocalCalls))]
    public async Task A_hash_cache_refuses_an_observed_entry_whatever_the_store_does(HashCall call, bool beforeTheBound)
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new Harness(_ => plain);
        var held = await harness.HoldObservedAsync(Fresh, Window, Far);
        harness.Time.Advance(beforeTheBound ? Fresh - TimeSpan.FromSeconds(1) : Fresh + TimeSpan.FromSeconds(1));
        if (call == HashCall.GetOrAddUnderTheKey)
        {
            plain.Store.HideFor(1);
        }

        var before = harness.HashTier.Total;
        var fromTheEntry = await AnswersFromTheEntryAsync(harness.HashCache, call, span: false, () => { });

        fromTheEntry.Should().BeFalse();
        harness.HashTier.Total.Should().BeGreaterThan(before);
        plain.Store.Removed.Should().BeEmpty();

        // A field write merges nothing from the observed entry: what it stores holds the written fields only.
        plain.Store.Put(Key, held);
        await harness.HashCache.SetAsync<string>(Key, new Dictionary<string, string?> { ["w"] = "1" }, Merge, Local, Ct);
        plain.Store.TryGetValue(Key, out var stored).Should().BeTrue();
        if (stored is not ObservedEntry)
        {
            ((ICacheEntry)stored!).Value.Should().BeAssignableTo<IDictionary<string, string?>>().Which.Keys.Should().BeEquivalentTo(["w"]);
        }
    }

    [Theory]
    [InlineData(Site.Read)]
    [InlineData(Site.RereadAfterAPeersEvent)]
    public async Task A_hash_cache_keeps_no_observed_entry_from_its_inner_tier(Site site)
    {
        if (site == Site.Read)
        {
            var plain = new PlainMemoryCacheFactory();
            using var harness = new Harness(_ => plain);
            harness.HashTier.Held = harness.ObservedHash(Fresh, Window, Far);

            (await harness.HashCache.GetAsync<string>(Key, Local, Ct)).Should().ContainKey("f");

            plain.Store.TryGetValue(Key, out _).Should().BeFalse();
            return;
        }

        using var cluster = new PeerCluster(new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero)));
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = (cluster.Add("a"), cluster.Add("b", telemetry: telemetry));
        b.Inner.Shape = entry => entry.Found
            ? CacheEntryFactory.CreateObserved(entry.Value!, entry.Expiration, new ObservedBounds(long.MaxValue - 1, long.MaxValue), entry.Metadata)
            : entry;
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };
        (await b.Cache.SetAsync<string>(Key, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" }, policy, Ct)).Should().BeTrue();
        b.Local.TryGetValue(Key, out _).Should().BeTrue();

        cluster.Redis.WriteQuietly(("z", "0"));
        (await a.Cache.SetAsync<string>(Key, new Dictionary<string, string?> { ["c"] = "3" }, Merge, policy, Ct)).Should().BeTrue();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse("the hash entry this node held is dropped");
        DroppedReasons(telemetry).Should().Equal("not_kept");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_cache_keeps_no_entry_from_a_tier_it_does_not_know(bool known)
    {
        var plain = new PlainMemoryCacheFactory();
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var (inner, tier) = known ? FrameTierDouble.ForHashCache() : TierDouble.Make<IHashCache, TierDouble>();
        tier.Held = new CacheEntryFactory().Create<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "A-f" }, time.GetUtcNow() + Far);
        using var cache = InMemoryMultilayer.HashCache(inner: inner, memory: plain, clock: time);

        for (var read = 0; read < 3; read++)
        {
            (await cache.GetAsync<string>(Key, Local, Ct)).Should().ContainKey("f");
        }

        tier.Count(nameof(IHashCache.GetCacheEntryAsync)).Should().Be(known ? 1 : 3);
        plain.Store.TryGetValue(Key, out _).Should().Be(known);
    }

    [Theory]
    [MemberData(nameof(ControlCalls))]
    public async Task A_hash_entry_is_served_and_merged_as_today(HashCall call, bool span)
    {
        using var harness = new Harness(clock => new OpenMemoryCacheFactory(clock));
        var entry = new CacheEntryFactory().Create<IDictionary<string, string?>>(
            new Dictionary<string, string?> { ["f"] = "A-f" },
            harness.Clock.GetUtcNow() + Far,
            EntryValidators.From("A-tag", null));
        harness.Store.Set(Key, entry);
        var before = harness.HashTier.Total;
        var generated = 0;

        (await AnswersFromTheEntryAsync(harness.HashCache, call, span, () => generated++)).Should().BeTrue();

        generated.Should().Be(0);
        harness.HashTier.Total.Should().Be(before, "the call answers from the local entry and sends nothing");
        if (call == HashCall.Get)
        {
            await harness.HashCache.SetAsync<string>(Key, new Dictionary<string, string?> { ["w"] = "1" }, Merge, Local, Ct);
            harness.Store.TryGetValue(Key, out var merged).Should().BeTrue();
            ((ICacheEntry)merged!).Value.Should().BeAssignableTo<IDictionary<string, string?>>().Which.Keys.Should().BeEquivalentTo(["f", "w"]);
        }
    }

    private static MultilayerHashCache CapturingHashCache(IHashCache inner, IMemoryCacheFactory memory, TimeProvider clock, List<ICacheEvent> events)
    {
        var options = new InMemoryCacheOptions();
        var cacheOptions = new CacheOptions { KeyNamespace = "test" };
        var topic = new Mock<ITopic<ICacheEvent>>();
        topic.Setup(t => t.PublishAsync(It.IsAny<ICacheEvent>(), It.IsAny<CancellationToken>())).Returns((ICacheEvent message, CancellationToken _) =>
        {
            lock (events)
            {
                events.Add(message);
            }

            return new ValueTask<bool>(true);
        });
        var provider = Substitute.For<ITopicProvider>();
        provider.Enabled.Returns(true);
        provider.Create(Arg.Any<TopicKey>()).Returns(topic.Object);
        var topics = Substitute.For<ITopicFactory>();
        topics.Get(Arg.Any<string?>()).Returns(provider);
        return RunTables.Track(new MultilayerHashCache(
            KnownCacheProviderNames.InMemory,
            inner,
            memory,
            NullChangeTokenFactory.Instance,
            topics,
            new CacheEventFactory(Options.Create(cacheOptions)),
            NullTelemetryProvider.Instance,
            options,
            options,
            cacheOptions,
            NullDistributedLock.Instance,
            NullCachePolicyFactory.Instance,
            clock,
            NullLogger.Instance));
    }

    private static string? Text(object? entry) => entry is ICacheEntry { Value: IDictionary<string, string?> fields } ? fields["f"] : null;

    private static string[] DroppedReasons(RecordingTelemetryProvider telemetry) =>
        [.. telemetry.Metrics.Where(m => m.Name == "uipath.caching.peer_refresh.dropped").SelectMany(m => Enumerable.Repeat(m.Properties!["reason"], (int)m.Value))];

    private static async Task<object?> ReadAsync(MultilayerHashCache cache, Replaced lookup) => lookup switch
    {
        Replaced.ItemByKey => await cache.GetItemAsync<string>(Key, "f", Local, Ct),
        Replaced.ItemBySpan => SpanReads.ReadItem<string>(cache, Key, "f", Ct),
        Replaced.Entry => (await cache.GetCacheEntryAsync<string>(Key, Local, Ct)).Value?["f"],
        _ => await cache.TimeToLiveAsync<string>(Key, Ct),
    };

    /// <summary>Whether the call's answer came out of the entry that the store holds: its field, its presence, its expiration or its metadata.</summary>
    private static async Task<bool> AnswersFromTheEntryAsync(MultilayerHashCache cache, HashCall call, bool span, Action generated)
    {
        CacheKey key = Key;
        string[] fields = ["f"];
        Task<IDictionary<string, string?>> Generate(CancellationToken token)
        {
            generated();
            return Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["g"] = "G" });
        }

        switch (call)
        {
            case HashCall.GetItem:
                return (span ? SpanReads.ReadItem<string>(cache, Key, "f", Ct) : await cache.GetItemAsync<string>(key, "f", Local, Ct)) == "A-f";
            case HashCall.Get:
                return (span ? SpanReads.ReadAll<string>(cache, Key, Ct) : await cache.GetAsync<string>(key, Local, Ct)).ContainsKey("f");
            case HashCall.GetFields:
                return (span ? SpanReads.ReadFields<string>(cache, Key, fields, Ct) : await cache.GetAsync<string>(key, fields, Local, Ct)).ContainsKey("f");
            case HashCall.Entry:
                return (span ? SpanReads.Entry<string>(cache, Key, Ct) : await cache.GetCacheEntryAsync<string>(key, Local, Ct)).Found;
            case HashCall.Contains:
                return span ? SpanReads.Contains<string>(cache, Key, Ct) : await cache.ContainsAsync<string>(key, Ct);
            case HashCall.TimeToLive:
                return (span ? SpanReads.TimeToLive<string>(cache, Key, Ct) : await cache.TimeToLiveAsync<string>(key, Ct)) is not null;
            case HashCall.ExpireTime:
                return (span ? SpanReads.ExpireTime<string>(cache, Key, Ct) : await cache.ExpireTimeAsync<string>(key, Ct)) is not null;
            case HashCall.Metadata:
                return (span ? SpanReads.Metadata<string>(cache, Key, Ct) : await cache.GetMetadataAsync<string>(key, Ct)) is not null;
            case HashCall.GetOrAddBeforeTheKey:
                return (await cache.GetOrAddAsync<string>(key, Generate, Local, Ct)).ContainsKey("f");
            default:
                return (await cache.GetOrAddAsync<string>(key, Generate, Locked, Ct)).ContainsKey("f");
        }
    }

    /// <summary>A string cache and a hash cache on one store and one clock, each over a tier that counts its calls and answers a miss.</summary>
    private sealed class Harness : IDisposable
    {
        public Harness(Func<TimeProvider, IMemoryCacheFactory> memory)
        {
            Time = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
            Clock = new CallClock(Time);
            Memory = memory(Clock);
            (var stringInner, StringTier) = FrameTierDouble.ForCache(Clock);
            (var hashInner, HashTier) = FrameTierDouble.ForHashCache();
            StringCache = InMemoryMultilayer.Cache(inner: stringInner, clock: Clock, memory: Memory);
            HashCache = InMemoryMultilayer.HashCache(inner: hashInner, memory: Memory, clock: Clock);
        }

        public ManualTimeProvider Time { get; }

        public CallClock Clock { get; }

        public IMemoryCacheFactory Memory { get; }

        public FrameTierDouble StringTier { get; }

        public FrameTierDouble HashTier { get; }

        public MultilayerCache StringCache { get; }

        public MultilayerHashCache HashCache { get; }

        public IMemoryCache Store => ((IHeldStore)Memory).Store;

        /// <summary>An observed entry whose value is a dictionary of the hash's type, judged now.</summary>
        public ICacheEntry<IDictionary<string, string?>> ObservedHash(TimeSpan fresh, TimeSpan window, TimeSpan utcLeft) =>
            CacheEntryFactory.CreateObserved<IDictionary<string, string?>>(
                new Dictionary<string, string?> { ["f"] = "A-f" },
                Clock.GetUtcNow() + utcLeft,
                ObservedBounds.From(Clock, Clock.GetTimestamp(), fresh, window),
                EntryValidators.From("A-tag", null));

        /// <summary>Has the string cache hold an observed entry under the key, and returns the entry the store holds.</summary>
        public async Task<object?> HoldObservedAsync(TimeSpan fresh, TimeSpan window, TimeSpan utcLeft)
        {
            var observed = ObservedHash(fresh, window, utcLeft);
            if (Memory is PlainMemoryCacheFactory plain)
            {
                plain.Store.Put(Key, observed);
                return observed;
            }

            StringTier.Held = observed;
            (await StringCache.GetAsync<IDictionary<string, string?>>(Key, Local, Ct)).Should().ContainKey("f");
            StringTier.Held = null;
            Store.TryGetValue(Key, out var held).Should().BeTrue();
            held.Should().BeAssignableTo<ObservedEntry>();
            return held;
        }

        public void Dispose()
        {
            Clock.Let();
            HashCache.Dispose();
            StringCache.Dispose();
        }
    }
}

/// <summary>A frame-tier hash cache that answers a set expiration to <c>ExpireTimeAsync</c>.</summary>
internal class ExpiringHashTier : FrameTierDouble
{
    public DateTimeOffset Expiration { get; set; }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        var answer = base.Invoke(targetMethod, args);
        return targetMethod!.Name == nameof(IHashCache.ExpireTimeAsync) ? new ValueTask<DateTimeOffset?>(Expiration) : answer;
    }
}
