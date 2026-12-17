using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Migration.Tests;

public sealed class DirectPeerTopicTests : RouterTestBase
{
    private static readonly TimeSpan Poll = TimeSpan.FromMilliseconds(100);

    private static readonly TopicKey DirectTopic = new("Item");

    /// <summary>The direct topic's name as the bus sees it: a topic key keeps names in lower case.</summary>
    private static readonly string Direct = DirectTopic.Name;

    private string RouterTopic => new TopicKey($"router:{CacheName}").Name;

    [Fact]
    public async Task A_write_and_a_remove_go_on_the_router_topic_and_the_direct_topic()
    {
        var node = NewNode(directTopic: DirectTopic);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        await node.Cache.RemoveAsync("k", Ct);

        Bus.Topics.Should().BeEquivalentTo(RouterTopic, Direct, RouterTopic, Direct);
        Bus.Events.Select(e => e.Type).Should().BeEquivalentTo(KnownEventTypes.CacheSet, KnownEventTypes.CacheSet, KnownEventTypes.CacheRemoved, KnownEventTypes.CacheRemoved);
        Bus.Events.Should().OnlyContain(e => e.Key == "k");
    }

    [Fact]
    public async Task A_clear_invalidates_the_router_topic_and_the_direct_topic()
    {
        var node = NewNode(directTopic: DirectTopic);

        await node.Cache.ClearAsync(Ct);

        Bus.Topics.Should().Contain(RouterTopic);
        Bus.Topics.Count(t => t == Direct).Should().Be(Bus.Topics.Count(t => t == RouterTopic), "every invalidation of the router topic also goes on the direct topic");
        Bus.Events.Should().OnlyContain(e => e.Type == KnownEventTypes.TopicInvalidated);
    }

    [Fact]
    public async Task Without_a_direct_topic_a_write_publishes_once_on_the_router_topic()
    {
        var node = NewNode();

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        Bus.Topics.Should().Equal(RouterTopic);
        ((IRouterParticipant)node.Cache).DirectTopic.Should().BeNull();
        Bus.Subscriptions.Should().Be(1, "a router that did not opt in subscribes to its own topic only");
    }

    [Fact]
    public async Task A_publish_that_missed_one_topic_is_sent_again_on_both()
    {
        var node = NewNode(directTopic: DirectTopic);
        Bus.FailNext = 1;

        await node.Cache.RemoveAsync("k", Ct);
        Bus.Topics.Should().HaveCount(1, "the first publish failed and the other topic took the removal; which of the two goes first does not matter");

        await node.Cache.FlushAsync();

        Bus.Topics.Skip(1).Should().BeEquivalentTo([RouterTopic, Direct], "the retrier sends the removal again on both topics");
    }

    [Fact]
    public async Task A_direct_nodes_event_evicts_the_routers_local_copy()
    {
        var node = NewNode(directTopic: DirectTopic);
        Store["k"] = new Item("v");
        await node.Cache.TryGetAsync("k", Ct);
        node.IsLocal("k").Should().BeTrue();

        await Bus.For(new Uri("urn:direct-node")).Create(DirectTopic).PublishAsync(Removed("urn:direct-node", "k"), Ct);

        node.IsLocal("k").Should().BeFalse("a direct cache of the value type changed the key");
    }

    [Fact]
    public async Task A_disposed_router_cache_drops_both_subscriptions()
    {
        var node = NewNode(directTopic: DirectTopic);
        Bus.Subscriptions.Should().Be(2);

        await node.StartStop(Ct);
        node.Cache.Dispose();

        Bus.Subscriptions.Should().Be(0);
    }

    [Fact]
    public async Task A_stopping_router_releases_each_router_topic_and_the_shared_direct_topic_once()
    {
        var released = new ConcurrentQueue<string>();
        var (core, router) = Started(new DefaultTopicKeyStrategy(), (key, _) =>
        {
            released.Enqueue(key.Name);
            return Task.CompletedTask;
        });

        await core.ReleaseLibraryAsync();

        released.Should().BeEquivalentTo(new TopicKey("router:first").Name, new TopicKey("router:second").Name, Direct);
        await router.DisposeAsync();
    }

    [Fact]
    public async Task A_strategy_that_names_no_topic_leaves_the_cache_on_its_own_topic()
    {
        var (_, router) = Started(new NoTopicKeys(), (_, _) => Task.CompletedTask);

        ((IRouterParticipant)router.Get<Item>("first")).DirectTopic.Should().BeNull();
        Bus.Subscriptions.Should().Be(2, "each of the two caches subscribes to its own topic only");
        await router.DisposeAsync();
    }

    [Fact]
    public async Task Leaving_bypass_waits_for_the_direct_topic_subscription_too()
    {
        var node = NewNode(directTopic: DirectTopic);
        await node.Router.EnterBypassAsync(Ct);
        Bus.UnsubscribedTopic = Direct;

        var leave = node.Router.LeaveBypassAsync(Ct);
        await node.Time.WaitForTimerWhileRunningAsync(Poll, leave, Ct);
        Clock.Advance(Poll);
        await node.Time.WaitForTimerWhileRunningAsync(Poll, leave, Ct);

        leave.IsCompleted.Should().BeFalse("direct nodes' events cannot be trusted before the direct topic's subscription is in place");
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        Bus.UnsubscribedTopic = null;

        Clock.Advance(Poll);
        await leave.WaitAsync(Ct);

        node.Router.Mode.Should().Be(RouterMode.Library);
    }

    [Fact]
    public void A_direct_topic_that_cannot_be_made_gives_back_the_router_topics_subscription()
    {
        Bus.FailCreate = new InvalidOperationException("no topic");
        Bus.FailCreateFor = Direct;

        var act = () => NewNode(directTopic: DirectTopic);

        act.Should().Throw<InvalidOperationException>().WithMessage("no topic");
        Bus.Subscriptions.Should().Be(0, "the router topic's subscription is disposed when the direct one fails");
    }

    [Theory]
    [InlineData("urn:direct-host", true)]
    [InlineData("urn:direct-host?stack=UiPath.Caching.Migration2", true)]
    [InlineData("urn:direct-host?x=1&mystack=UiPath.Caching.Migration", true)]
    [InlineData("urn:router-host?x=1&stack=UiPath.Caching.Migration", false)]
    [InlineData(null, false)]
    public void On_the_direct_topic_only_a_routers_whole_stack_pair_marks_an_event_as_a_routers(string? source, bool applied)
    {
        var own = RouterServiceCollectionExtensions.StackIdentity(new Uri("urn:router-host"), "1");
        var evicted = new List<string>();
        var direct = new PeerObserver(own, evicted.Add, () => evicted.Add("*"), skipRouters: true);

        direct.OnNext(Removed(source ?? RouterServiceCollectionExtensions.StackIdentity(new Uri("urn:router-host"), "2").ToString(), "k"));

        evicted.Should().HaveCount(applied ? 1 : 0, $"{source ?? "a peer router's identity"} is {(applied ? "not " : string.Empty)}a router");
    }

    [Fact]
    public void On_the_direct_topic_the_observer_drops_its_own_and_every_routers_events()
    {
        var own = RouterServiceCollectionExtensions.StackIdentity(new Uri("urn:router-host"), "1");
        var peer = RouterServiceCollectionExtensions.StackIdentity(new Uri("urn:router-host"), "2").ToString();
        var evicted = new List<string>();
        var direct = new PeerObserver(own, evicted.Add, () => evicted.Add("*"), skipRouters: true);
        var routerTopic = new PeerObserver(own, evicted.Add, () => evicted.Add("*"));

        direct.OnNext(Removed(own.ToString(), "own"));
        direct.OnNext(Removed(peer, "peer-router"));
        direct.OnNext(Removed("urn:direct-host", "direct"));
        routerTopic.OnNext(Removed(own.ToString(), "own"));
        routerTopic.OnNext(Removed(peer, "peer-router"));

        evicted.Should().Equal(["direct", "peer-router"], "a peer router's event is applied once, from the router topic, and an own event never");
    }

    private static CacheEvent Removed(string source, string key) => new()
    {
        Id = Guid.NewGuid().ToString("N"),
        Source = new Uri(source),
        Type = KnownEventTypes.CacheRemoved,
        Data = new CacheEventData(CacheKey.Verbatim(key)),
    };

    /// <summary>A started router with two caches of one value type, whose library names a direct topic with <paramref name="topicKeys"/>.</summary>
    private (RouterCore Core, Router Router) Started(ITopicKeyStrategy topicKeys, Func<TopicKey, CancellationToken, Task> releaseTopic)
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        RoutedCache<Item> Cache(string name) => new(core, new RouterCacheRegistration<Item> { Name = name, Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key });
        var router = new Router(core, [("first", typeof(Item), Cache("first")), ("second", typeof(Item), Cache("second"))]);
        var made = Parts(new FakeMigrationCache());
        var parts = new LibraryParts(made.Store, made.Connection, made.Topics, made.Events, made.Source, made.LibrarySettleWithin, ReleaseTopic: releaseTopic, DirectTopics: topicKeys);
        core.UseLibrary(_ => Task.FromResult(parts));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        return (core, router);
    }

    private sealed class NoTopicKeys : ITopicKeyStrategy
    {
        public TopicKey GetTopicKey(Type topicType) => default;
    }
}
