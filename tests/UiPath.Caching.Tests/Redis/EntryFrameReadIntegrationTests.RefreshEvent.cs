using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using NSubstitute;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

public sealed partial class EntryFrameReadIntegrationTests
{
    // Task 2.5 drops a copy on a refresh event; a copy adopted from a frame must not come back with a longer life.
    [Theory]
    [InlineData(Scripts.On)]
    [InlineData(Scripts.Off)]
    public async Task A_refresh_event_does_not_renew_a_copy_adopted_from_a_frame(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts);
        var b = h.Build(h.Redis, broadcast: true, name: "b");
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, "A", TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(70));
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        b.Holds(key).Should().BeTrue();

        var sent = new List<ICacheEvent>();
        var topic = new Mock<ITopic<ICacheEvent>>();
        topic.Setup(t => t.PublishAsync(It.IsAny<ICacheEvent>(), It.IsAny<CancellationToken>()))
            .Callback((ICacheEvent message, CancellationToken _) => sent.Add(message))
            .Returns(new ValueTask<bool>(true));
        var topics = Substitute.For<ITopicProvider>();
        topics.Create(Arg.Any<TopicKey>()).Returns(topic.Object);
        var publisher = new CacheEventPublisher(KnownCacheProviderNames.InMemoryRedis, topics, b.PeerEvents, NullLogger.Instance);
        await publisher.CacheRefreshedAsync(new CacheEntryOptions { CacheKey = key, CallerKey = key, TopicKey = new TopicKey("topic"), Expiration = h.Time.GetUtcNow().AddHours(1) });
        h.ClearLog();
        b.Deliver(sent.Should().ContainSingle().Subject);

        h.TakeLog().Should().BeEmpty("the event reaches no command");
        h.Time.Advance(TimeSpan.FromSeconds(11));
        (await h.Db.KeyExistsAsync(raw)).Should().BeTrue("the key is still in Redis");
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Found.Should().BeFalse();
    }
}
