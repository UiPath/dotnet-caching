using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.MessagePack;

namespace UiPath.Caching.Tests;

public class PeerChangesTests
{
    [Theory]
    [InlineData(KnownEventTypes.CacheRemoved, (int)EventCause.None, (int)PeerChange.Removal)]
    [InlineData(KnownEventTypes.TopicInvalidated, (int)EventCause.None, (int)PeerChange.Removal)]
    [InlineData(KnownEventTypes.CacheSet, (int)EventCause.None, (int)PeerChange.Write)]
    [InlineData(KnownEventTypes.CacheRefreshed, (int)EventCause.None, (int)PeerChange.None)]
    [InlineData(KnownEventTypes.CacheRemoved, (int)EventCause.Write, (int)PeerChange.Write)]
    [InlineData(KnownEventTypes.TopicInvalidated, (int)EventCause.Write, (int)PeerChange.Write)]
    [InlineData(KnownEventTypes.CacheRemoved, (int)EventCause.Fill, (int)PeerChange.None)]
    [InlineData(KnownEventTypes.CacheSet, (int)EventCause.Fill, (int)PeerChange.None)]
    [InlineData(KnownEventTypes.CacheRemoved, (int)EventCause.Refresh, (int)PeerChange.None)]
    [InlineData(KnownEventTypes.CacheRemoved, (int)EventCause.Undo, (int)PeerChange.Undo)]
    public void The_cause_of_an_event_wins_over_its_type_before_and_after_the_wire(string type, int cause, int expected)
    {
        var data = new CacheEventData("k", PeerChanges.PropertiesOf((EventCause)cause));
        var source = new Uri("urn:node-a");
        var @event = new CacheEvent { Id = "1", Type = type, Source = source, Data = data };
        var cloud = new CacheCloudEventWrapper(new CloudEvent { Id = "1", Type = type, Source = source, Data = data, Time = DateTimeOffset.UnixEpoch });

        PeerChanges.Of(@event).Should().Be((PeerChange)expected);
        PeerChanges.Of(Carried(new CacheEventFormatter(), @event)).Should().Be((PeerChange)expected);
        PeerChanges.Of(Carried(new MessagePackEventFormatter(), @event)).Should().Be((PeerChange)expected);
        PeerChanges.Of(Carried(new CacheEventFormatterProxy(new JsonEventFormatter<CacheEventData>()), cloud)).Should().Be((PeerChange)expected);
    }

    /// <summary>3.1.x nodes share the topics in a rolling upgrade. They take a removal with properties for a refresh, which can put the removed value back, and a set with properties for no write, unless the write's version or fields are there. The version with no value is that sign: it carries nothing to apply.</summary>
    [Theory]
    [InlineData((int)EventCause.Write, "write")]
    [InlineData((int)EventCause.Fill, "fill")]
    [InlineData((int)EventCause.Refresh, "refresh")]
    [InlineData((int)EventCause.Undo, "undo")]
    public void An_event_that_tells_its_cause_reads_as_a_plain_one_on_a_3_1_node(int cause, string text)
    {
        var data = new CacheEventData("k", PeerChanges.PropertiesOf((EventCause)cause));
        var source = new Uri("urn:node-a");
        var @event = new CacheEvent { Id = "1", Type = KnownEventTypes.CacheRemoved, Source = source, Data = data };
        var cloud = new CacheCloudEventWrapper(new CloudEvent { Id = "1", Type = KnownEventTypes.CacheRemoved, Source = source, Data = data, Time = DateTimeOffset.UnixEpoch });
        var json = new CacheEventFormatter();
        var cloudJson = new CacheEventFormatterProxy(new JsonEventFormatter<CacheEventData>());

        foreach (var body in new[] { json.Encode(@event), cloudJson.Encode(cloud) })
        {
            Encoding.UTF8.GetString(body.Span).Should().Contain($$"""{"_cause_":"{{text}}","_version_":null}""");
        }

        foreach (var decoded in new[] { Carried(json, @event), Carried(new MessagePackEventFormatter(), @event), Carried(cloudJson, cloud) })
        {
            decoded.Data!.Properties.Should().ContainKey(KnownFieldNames.VersionKey).WhoseValue.Should().BeNull();
        }
    }

    [Fact]
    public void A_cause_or_a_prefix_that_cannot_be_read_counts_as_none()
    {
        using var broken = JsonDocument.Parse("\"\\ud800\"");
        ICacheEvent Event(string type, string name) => new CacheEvent
        {
            Id = "1",
            Type = type,
            Source = new Uri("urn:node-a"),
            Data = new CacheEventData("k", new Dictionary<string, object?> { [name] = broken.RootElement }),
        };

        PeerChanges.Of(Event(KnownEventTypes.CacheRemoved, KnownFieldNames.CauseKey)).Should().Be(PeerChange.Removal);
        PeerChanges.Of(Event(KnownEventTypes.CacheSet, KnownFieldNames.CauseKey)).Should().Be(PeerChange.Write);
        PeerChanges.PrefixOf(Event(KnownEventTypes.TopicInvalidated, KnownFieldNames.PrefixKey)).Should().BeEmpty();
    }

    [Fact]
    public void An_unknown_cause_reads_as_the_type_of_the_event()
    {
        var @event = new CacheEvent
        {
            Id = "1",
            Type = KnownEventTypes.CacheRemoved,
            Source = new Uri("urn:node-a"),
            Data = new CacheEventData("k", new Dictionary<string, object?> { [KnownFieldNames.CauseKey] = "later" }),
        };

        PeerChanges.Of(Carried(new CacheEventFormatter(), @event)).Should().Be(PeerChange.Removal);
    }

    [Fact]
    public void The_prefix_of_a_clear_survives_the_wire_and_is_empty_without_one()
    {
        static ICacheEvent Clear(IDictionary<string, object?>? properties) => new CacheEvent
        {
            Id = "1",
            Type = KnownEventTypes.TopicInvalidated,
            Source = new Uri("urn:node-a"),
            Data = new CacheEventData(KnownFieldNames.AllKeys, properties),
        };
        var some = Clear(new Dictionary<string, object?> { [KnownFieldNames.PrefixKey] = "users:" });

        PeerChanges.PrefixOf(some).Should().Be("users:");
        PeerChanges.PrefixOf(Carried(new CacheEventFormatter(), some)).Should().Be("users:");
        PeerChanges.PrefixOf(Carried(new MessagePackEventFormatter(), some)).Should().Be("users:");
        PeerChanges.Of(some).Should().Be(PeerChange.Removal);
        PeerChanges.PrefixOf(Clear(null)).Should().BeEmpty();
    }

    private static ICacheEvent Carried(IEventFormatterProxy<ICacheEvent> formatter, ICacheEvent @event) => formatter.Decode(formatter.Encode(@event))!;
}
