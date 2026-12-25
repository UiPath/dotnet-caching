using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>An event that carries an expiration or metadata drops a peer's copy over a shared tier, so its next read asks that tier; with no shared tier, or in a hash, it renews the copy.</summary>
public class PeerRefreshEventTests
{
    private const string Key = "k";
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly CachePolicy HourCap = new() { LocalExpiration = TimeSpan.FromHours(1) };
    private static readonly CachePolicy TwoHourCap = new() { LocalExpiration = TimeSpan.FromHours(2) };

    public enum Sender
    {
        CacheRefreshed,
        MetadataUpdatedWithExpiration,
        MetadataUpdatedWithMetadataAlone,
        CacheSetWithExpiration,
        CustomTokenFactory,
    }

    public enum InnerRefresh
    {
        AnswersFalse,
        Throws,
        NeverAnswers,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_refresh_event_never_renews_a_peers_copy_on_a_shared_tier()
    {
        var clock = new ManualTimeProvider(Start);
        using var shared = new CachePeers(clock);
        var a = shared.Add("a");
        var b = shared.Add("b");
        shared.Store.Remaining[Key] = TimeSpan.FromSeconds(10);
        await Holding(shared, b, HourCap);
        a.Inner.OnRefresh = (_, _) => Task.FromResult(false);
        shared.AutoDeliver = false;

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct)).Should().BeFalse();
        shared.Deliver(b, RefreshEvent(a));

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        clock.Advance(TimeSpan.FromSeconds(11));
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        shared.Store.RemoveQuietly(Key);
        var before = b.Inner.SingleReads;
        (await b.Cache.GetAsync<string>(Key, HourCap, Ct)).Should().BeNull();
        b.Inner.SingleReads.Should().Be(before + 1);
    }

    [Theory]
    [InlineData(Sender.CacheRefreshed)]
    [InlineData(Sender.MetadataUpdatedWithExpiration)]
    [InlineData(Sender.MetadataUpdatedWithMetadataAlone)]
    [InlineData(Sender.CacheSetWithExpiration)]
    [InlineData(Sender.CustomTokenFactory)]
    public async Task An_event_that_carries_an_expiration_or_metadata_drops_the_copy_whatever_its_type_or_sender(Sender sender)
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var b = peers.Add("b", tokens: sender == Sender.CustomTokenFactory ? static inner => new CustomTokens(inner) : null);
        await Holding(peers, b, HourCap);
        var (publisher, sent, events) = Publisher();
        var options = new CacheEntryOptions { CacheKey = Key, CallerKey = Key, TopicKey = new TopicKey("topic"), Expiration = Start.AddHours(1) };

        switch (sender)
        {
            case Sender.CacheRefreshed or Sender.CustomTokenFactory:
                await publisher.CacheRefreshedAsync(options);
                break;
            case Sender.MetadataUpdatedWithExpiration:
                await publisher.MetadataUpdatedAsync(options);
                break;
            case Sender.MetadataUpdatedWithMetadataAlone:
                await publisher.MetadataUpdatedAsync(options with { Expiration = default, Metadata = new Dictionary<string, string?> { ["m"] = "1" } });
                break;
            case Sender.CacheSetWithExpiration:
                sent.Add(events.Create(KnownCacheProviderNames.InMemoryRedis, KnownEventTypes.CacheSet, new CacheEventData(Key, new Dictionary<string, object?> { [KnownFieldNames.ExpirationKey] = Start.AddHours(1) })));
                break;
        }

        peers.Deliver(b, sent.Should().ContainSingle().Subject);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task After_a_refresh_that_landed_a_peer_takes_the_expiration_from_the_shared_tier()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a");
        var b = peers.Add("b");
        await Holding(peers, b, TwoHourCap);
        DateTimeOffset? asked = null;
        a.Inner.OnRefresh = (_, expiration) =>
        {
            asked = expiration;
            peers.Store.Remaining[Key] = expiration.AddSeconds(-1) - Start;
            return Task.FromResult(true);
        };
        peers.AutoDeliver = false;

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct)).Should().BeTrue();
        peers.Deliver(b, RefreshEvent(a));
        var before = b.Inner.SingleReads;

        (await b.Cache.GetAsync<string>(Key, TwoHourCap, Ct)).Should().Be("v");
        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out ICacheEntry<string>? held).Should().BeTrue();
        held!.Expiration.Should().Be(asked!.Value.AddSeconds(-1));
    }

    [Theory]
    [InlineData(InnerRefresh.AnswersFalse)]
    [InlineData(InnerRefresh.Throws)]
    [InlineData(InnerRefresh.NeverAnswers)]
    public async Task After_a_refresh_that_failed_no_node_holds_the_value(InnerRefresh outcome)
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a");
        var b = peers.Add("b");
        (await a.Cache.SetAsync(Key, "v", null, Ct)).Should().BeTrue();
        await Holding(peers, b, HourCap, write: false);
        a.Local.TryGetValue(Key, out _).Should().BeTrue();
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.OnRefresh = (_, _) =>
        {
            asked.TrySetResult();
            return outcome switch
            {
                InnerRefresh.AnswersFalse => Task.FromResult(false),
                InnerRefresh.Throws => Task.FromException<bool>(new InvalidOperationException("refresh failed")),
                _ => never.Task,
            };
        };
        peers.AutoDeliver = false;

        var call = a.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct).AsTask();
        await asked.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        peers.Deliver(b, RefreshEvent(a));

        a.Local.TryGetValue(Key, out _).Should().BeFalse();
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        never.TrySetResult(false);
        (await call).Should().BeFalse();
    }

    [Fact]
    public async Task The_node_that_refreshes_drops_its_own_copy_as_today()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a");
        (await a.Cache.SetAsync(Key, "v", null, Ct)).Should().BeTrue();
        a.Local.TryGetValue(Key, out _).Should().BeTrue();
        a.Inner.OnRefresh = (_, _) => Task.FromResult(true);

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct)).Should().BeTrue();

        a.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_peers_write_is_still_reread_and_not_dropped()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a");
        var b = peers.Add("b");
        (await a.Cache.SetAsync(Key, "old", null, Ct)).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("old");
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("old");
        var before = b.Inner.SingleReads;

        (await a.Cache.SetAsync(Key, "new", null, Ct)).Should().BeTrue();
        await b.Settled();

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out ICacheEntry<string>? held).Should().BeTrue();
        held!.Value.Should().Be("new");
    }

    [Fact]
    public async Task On_the_InMemory_provider_a_refresh_event_renews_the_copy_as_today()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a", shared: false);
        var b = peers.Add("b", shared: false);
        (await b.Cache.SetAsync(Key, "v", null, Ct)).Should().BeTrue();
        (await a.Cache.SetAsync(Key, "v", null, Ct)).Should().BeTrue();
        a.Published.Clear();
        peers.AutoDeliver = false;

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromMinutes(1), null, Ct)).Should().BeTrue();
        a.Local.TryGetValue(Key, out ICacheEntry<string>? own).Should().BeTrue();
        var refreshed = RefreshEvent(a);
        peers.Deliver(b, refreshed);

        b.Local.TryGetValue(Key, out ICacheEntry<string>? held).Should().BeTrue();
        held!.Value.Should().Be("v");
        held.Expiration.Should().Be((DateTimeOffset)refreshed.Data!.Properties![KnownFieldNames.ExpirationKey]!);
        own!.Expiration.Should().Be(held.Expiration);
    }

    [Fact]
    public async Task A_hash_cache_renews_on_a_refresh_event_as_today()
    {
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10) };
        using var cluster = new PeerCluster(new ManualTimeProvider(Start));
        var a = cluster.Add("a");
        var b = cluster.Add("b");
        var fields = new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" };
        (await a.Cache.SetAsync<string>(Key, fields, policy, Ct)).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().BeEquivalentTo(fields);
        cluster.AutoDeliver = false;

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromMinutes(1), policy, Ct)).Should().BeTrue();
        var refreshed = a.Published[^1];
        refreshed.Type.Should().Be(KnownEventTypes.CacheRefreshed);
        cluster.Deliver(b, refreshed);

        b.Local.TryGetValue(Key, out ICacheEntry<IDictionary<string, string?>>? held).Should().BeTrue();
        held!.Value.Should().BeEquivalentTo(fields);
        held.Expiration.Should().Be((DateTimeOffset)refreshed.Data!.Properties![KnownFieldNames.ExpirationKey]!);
    }

    [Fact]
    public async Task On_the_InMemory_provider_a_hash_refresh_renews_a_peers_copy()
    {
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10) };
        using var cluster = new PeerCluster(new ManualTimeProvider(Start));
        var a = cluster.Add("a", shared: false);
        var b = cluster.Add("b", shared: false);
        var fields = new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" };
        (await b.Cache.SetAsync<string>(Key, fields, policy, Ct)).Should().BeTrue();
        cluster.AutoDeliver = false;

        (await a.Cache.SetAsync<string>(Key, fields, policy, Ct)).Should().BeTrue();
        a.Published.Clear();

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromMinutes(1), policy, Ct)).Should().BeTrue();
        var refreshed = a.Published.Should().ContainSingle().Subject;
        refreshed.Type.Should().Be(KnownEventTypes.CacheRefreshed);
        cluster.Deliver(b, refreshed);

        b.Local.TryGetValue(Key, out ICacheEntry<IDictionary<string, string?>>? held).Should().BeTrue();
        held!.Value.Should().BeEquivalentTo(fields);
        held.Expiration.Should().Be((DateTimeOffset)refreshed.Data!.Properties![KnownFieldNames.ExpirationKey]!);
    }

    [Fact]
    public async Task On_the_InMemory_provider_a_refresh_whose_publish_throws_answers_false_and_keeps_the_copy()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a", shared: false);
        (await a.Cache.SetAsync(Key, "v", null, Ct)).Should().BeTrue();
        a.Local.TryGetValue(Key, out ICacheEntry<string>? written).Should().BeTrue();
        a.OnPublish = () => throw new InvalidOperationException("down");

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromMinutes(1), null, Ct)).Should().BeFalse();

        a.Local.TryGetValue(Key, out ICacheEntry<string>? held).Should().BeTrue();
        held.Should().BeSameAs(written);
    }

    [Fact]
    public async Task A_peer_that_held_validators_loses_them_with_the_entry()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, LocalExpiration = TimeSpan.FromMinutes(10), FailSafeCooldown = TimeSpan.Zero };
        using var peers = new CachePeers(new ManualTimeProvider(Start));
        var a = peers.Add("a");
        var b = peers.Add("b");
        (await ((ICache)b.Cache).GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.Modified("v1", "e1")), policy, Ct)).Should().Be("v1");
        await b.Settled();
        a.Inner.OnRefresh = (_, _) => Task.FromResult(true);
        peers.AutoDeliver = false;

        (await a.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct)).Should().BeTrue();
        peers.Deliver(b, RefreshEvent(a));
        peers.Store.RemoveQuietly(Key);
        var contexts = new List<GeneratorContext<string>>();

        Task<GeneratorResult<string>> Record(int state, GeneratorContext<string> context, CancellationToken token)
        {
            contexts.Add(context);
            return Task.FromResult(context.Modified("v2"));
        }

        (await ((ICache)b.Cache).GetOrAddAsync<string, int>(Key, 0, Record, policy, Ct)).Should().Be("v2");

        contexts.Should().ContainSingle().Which.HasPreviousValue.Should().BeFalse();
    }

    /// <summary>Node <paramref name="b"/> reads <c>v</c> into its local tier; the store holds it unless <paramref name="write"/> is false.</summary>
    private static async Task Holding(CachePeers peers, CachePeers.Node b, CachePolicy policy, bool write = true)
    {
        if (write)
        {
            peers.Store.WriteQuietly(Key, "v");
        }

        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("v");
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
    }

    private static ICacheEvent RefreshEvent(CachePeers.Node node)
    {
        var refreshed = node.Published[^1];
        refreshed.Type.Should().Be(KnownEventTypes.CacheRefreshed);
        return refreshed;
    }

    /// <summary>A publisher of another node, whose events the test collects and delivers.</summary>
    private static (CacheEventPublisher Publisher, List<ICacheEvent> Sent, CacheEventFactory Events) Publisher()
    {
        var sent = new List<ICacheEvent>();
        var topic = new Mock<ITopic<ICacheEvent>>();
        topic.Setup(t => t.PublishAsync(It.IsAny<ICacheEvent>(), It.IsAny<CancellationToken>()))
            .Callback((ICacheEvent message, CancellationToken _) => sent.Add(message))
            .Returns(new ValueTask<bool>(true));
        var topics = Substitute.For<ITopicProvider>();
        topics.Create(Arg.Any<TopicKey>()).Returns(topic.Object);
        var events = new CacheEventFactory(Options.Create(new CacheOptions { KeyNamespace = "test", SourceUri = new Uri("urn:node:publisher") }));
        return (new CacheEventPublisher(KnownCacheProviderNames.InMemoryRedis, topics, events, NullLogger.Instance), sent, events);
    }

    /// <summary>A factory the cache knows nothing of, whose tokens only change.</summary>
    private sealed class CustomTokens(IChangeTokenFactory inner) : IChangeTokenFactory
    {
        public ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, string cacheName, Type entryType) =>
            new CustomToken(inner.Create(token, topic, cacheName, entryType));
    }

    private sealed class CustomToken(ICacheChangeToken inner) : ICacheChangeToken, IDisposable
    {
        public IDictionary<string, string?>? Metadata => inner.Metadata;

        public bool MetadataHasChanged => inner.MetadataHasChanged;

        public DateTimeOffset? Expiration => inner.Expiration;

        public string? TransportId => inner.TransportId;

        public bool HasChanged => inner.HasChanged;

        public bool ActiveChangeCallbacks => inner.ActiveChangeCallbacks;

        public IDisposable RegisterChangeCallback(Action<object?> callback, object? state) => inner.RegisterChangeCallback(callback, state);

        public void Dispose() => (inner as IDisposable)?.Dispose();
    }
}
