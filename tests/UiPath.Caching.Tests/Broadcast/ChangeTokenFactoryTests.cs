using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class ChangeTokenFactoryTests
{
    private const string Key = "k";

    private static readonly Uri Self = new("urn:self");
    private static readonly Uri Peer = new("urn:peer");

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private ChangeTokenFactory<RedisValue> Sut { get => field ??= _fixture.Create<ChangeTokenFactory<RedisValue>>(); set; } = null;

    [Fact]
    public void NotNullable_change_token() =>
        Sut.Create(_fixture.Create<string>(), _fixture.Create<ITopic<ICacheEvent>>(), _fixture.Create<string>(), _fixture.Create<Type>()).Should().NotBeNull();

    [Fact]
    public void NotNullable_change_InMemory() =>
        Sut.Create(_fixture.Create<string>(), _fixture.Create<ITopic<ICacheEvent>>(), "InMemory", _fixture.Create<Type>()).Should().NotBeNull();

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemory, false)]
    [InlineData(KnownCacheProviderNames.InMemory, true)]
    [InlineData(KnownCacheProviderNames.InMemoryStreams, false)]
    [InlineData(KnownCacheProviderNames.InMemoryPubSub, true)]
    public void A_token_of_the_in_memory_cache_changes_on_a_removal_and_not_on_a_write(string cacheName, bool sharedContext)
    {
        var token = Token(cacheName, sharedContext);

        token.OnNext(Event(KnownEventTypes.CacheSet, Peer));
        token.HasChanged.Should().BeFalse("a memory-only cache takes removals and refreshes alone");

        token.OnNext(Event(KnownEventTypes.CacheRemoved, Peer));
        token.HasChanged.Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_token_of_a_layered_cache_changes_on_a_peer_s_write_and_not_on_this_node_s_own(bool sharedContext)
    {
        var token = Token(KnownCacheProviderNames.InMemoryRedis, sharedContext);

        token.OnNext(Event(KnownEventTypes.CacheSet, Self));
        token.HasChanged.Should().BeFalse("the event came from this node");

        token.OnNext(Event(KnownEventTypes.CacheSet, Peer));
        token.HasChanged.Should().BeTrue();
    }

    [Fact]
    public void A_token_of_a_node_with_no_source_uri_does_not_change_on_its_own_event()
    {
        IMaskedChangeTokenFactory sut = Factory(source: null);
        var token = sut.Create(Key, Topic(), typeof(string), Key, sut.CreateContext(KnownCacheProviderNames.InMemoryRedis, KeyMasker.Off));

        // The event factory stamps the machine URI on such a node's events.
        ((ChangeToken<byte[]>)token).OnNext(Event(KnownEventTypes.CacheSet, CacheOptions.MachineUri));

        token.HasChanged.Should().BeFalse("the event came from this node");
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void Every_token_of_a_cache_treats_a_subscription_gap_as_the_cache_asked(bool ignoreSubscriptionGaps, bool expired)
    {
        IMaskedChangeTokenFactory sut = Factory();
        var context = sut.CreateContext(KnownCacheProviderNames.InMemoryRedis, KeyMasker.Off, ignoreSubscriptionGaps);
        var first = sut.Create(Key, Topic(), typeof(string), Key, context);
        var second = sut.Create("other", Topic(), typeof(string), "other", context);

        ((IMissedEventsObserver)first).OnEventsMissed(MissedEventsReason.SubscriptionGap);
        ((IMissedEventsObserver)second).OnEventsMissed(MissedEventsReason.SubscriptionGap);

        first.HasChanged.Should().Be(expired);
        second.HasChanged.Should().Be(expired);

        ((IMissedEventsObserver)first).OnEventsMissed(MissedEventsReason.Lost);
        first.HasChanged.Should().BeTrue("a known loss expires the entry whatever the cache keeps over a gap");
    }

    [Fact]
    public void A_context_that_this_factory_did_not_make_is_refused_with_both_types_named()
    {
        IMaskedChangeTokenFactory sut = Factory();
        IMaskedChangeTokenFactory other = new ChangeTokenFactory<string>(Options.Create(new CacheOptions { SourceUri = Self }), Substitute.For<ISerializerProxy<string>>(), NullLoggerFactory.Instance, NullTelemetryProvider.Instance);
        var foreign = other.CreateContext(KnownCacheProviderNames.InMemoryRedis, KeyMasker.Off);
        var topic = Topic();

        var creating = () => sut.Create(Key, topic, typeof(string), Key, foreign);

        creating.Should().Throw<ArgumentException>().WithParameterName("context")
            .Which.Message.Should().Contain(typeof(ChangeToken<byte[]>.Context).ToString()).And.Contain(foreign.GetType().ToString());
        topic.DidNotReceiveWithAnyArgs().Subscribe(default!);
    }

    private static ChangeTokenFactory<byte[]> Factory() => Factory(Self);

    private static ChangeTokenFactory<byte[]> Factory(Uri? source) =>
        new(Options.Create(new CacheOptions { SourceUri = source }), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, NullTelemetryProvider.Instance);

    /// <summary>A token made as a custom caller makes one, or as a cache makes its own with the context its tokens share.</summary>
    private static ChangeToken<byte[]> Token(string cacheName, bool sharedContext)
    {
        var sut = Factory();
        IMaskedChangeTokenFactory masked = sut;
        var token = sharedContext
            ? masked.Create(Key, Topic(), typeof(string), Key, masked.CreateContext(cacheName, KeyMasker.Off))
            : sut.Create(Key, Topic(), cacheName, typeof(string));
        return (ChangeToken<byte[]>)token;
    }

    private static ITopic<ICacheEvent> Topic()
    {
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        topic.TopicKey.Returns(new TopicKey("t"));
        return topic;
    }

    private static TestCacheEvent Event(string type, Uri source) =>
        new() { Id = Guid.NewGuid().ToString(), Type = type, Source = source, Data = new CacheEventData(Key) };
}
