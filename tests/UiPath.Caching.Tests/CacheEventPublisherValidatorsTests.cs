using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Tests;

public class CacheEventPublisherValidatorsTests
{
    [Fact]
    public async Task A_set_event_never_carries_validators()
    {
        var published = await PublishMetadata(EntryValidators.From("tag", null)!, PublishPeerSet);

        published.Properties.Should().NotContainKey(KnownFieldNames.PeerMetadataKey);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_metadata_update_event_never_carries_validators(bool viaInterface)
    {
        var published = await PublishMetadata(
            EntryValidators.From("tag", null)!,
            (publisher, options) => PublishMetadataUpdate(publisher, options, viaInterface));

        published.Properties![KnownFieldNames.MetadataKey].Should().BeNull();
    }

    [Fact]
    public async Task Other_metadata_is_published_as_before()
    {
        var metadata = new Dictionary<string, string?> { ["etag"] = "user metadata" };

        var set = await PublishMetadata(metadata, PublishPeerSet);
        var updated = await PublishMetadata(metadata, (publisher, options) => PublishMetadataUpdate(publisher, options, viaInterface: false));
        var updatedViaInterface = await PublishMetadata(metadata, (publisher, options) => PublishMetadataUpdate(publisher, options, viaInterface: true));

        set.Properties![KnownFieldNames.PeerMetadataKey].Should().BeSameAs(metadata);
        updated.Properties![KnownFieldNames.MetadataKey].Should().BeSameAs(metadata);
        updatedViaInterface.Properties![KnownFieldNames.MetadataKey].Should().BeSameAs(metadata);
    }

    private static ValueTask<bool> PublishPeerSet(CacheEventPublisher publisher, CacheEntryOptions options) =>
        publisher.CacheSetAsync(options, typeof(string), 1, new Dictionary<string, byte[]?>(), EventCause.None);

    private static ValueTask<bool> PublishMetadataUpdate(CacheEventPublisher publisher, CacheEntryOptions options, bool viaInterface) =>
        viaInterface ? publisher.MetadataUpdatedAsync((ICacheEntryOptions)options, typeof(string)) : publisher.MetadataUpdatedAsync(options, typeof(string));

    private static async Task<CacheEventData> PublishMetadata(
        IDictionary<string, string?> metadata,
        Func<CacheEventPublisher, CacheEntryOptions, ValueTask<bool>> publish)
    {
        CacheEventData? published = null;
        var factory = Substitute.For<ICacheEventFactory>();
        factory.Create("cache", Arg.Any<string>(), Arg.Do<CacheEventData>(data => published = data))
            .Returns(Substitute.For<ICacheEvent>());
        var topics = Substitute.For<ITopicProvider>();
        topics.Create(Arg.Any<TopicKey>()).PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>()).Returns(true);
        var publisher = new CacheEventPublisher("cache", topics, factory, NullLogger.Instance);
        var options = new CacheEntryOptions
        {
            CacheKey = new CacheKey("key"),
            TopicKey = "topic",
            Metadata = metadata,
        };

        (await publish(publisher, options)).Should().BeTrue();

        Assert.NotNull(published);
        return published;
    }
}
