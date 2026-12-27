using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Migration.Tests;

public sealed class PeerObserverTests
{
    private static readonly Uri Own = new("urn:own");
    private static readonly Uri Peer = new("urn:peer");
    private static readonly string[] TwoKeys = ["a", "b"];

    private readonly List<string> _log = [];

    [Fact]
    public void A_list_of_keys_as_an_array_evicts_exactly_those_keys_and_does_not_clear()
    {
        Observer().OnNext(Carrying(Peer, TwoKeys));

        _log.Should().Equal("evict:a", "evict:b");
    }

    [Fact]
    public void A_list_of_keys_as_a_sequence_evicts_exactly_those_keys_and_does_not_clear()
    {
        Observer().OnNext(Carrying(Peer, new List<string> { "a", "b", "c" }.Select(key => key)));

        _log.Should().Equal("evict:a", "evict:b", "evict:c");
    }

    [Fact]
    public void A_list_of_keys_decoded_as_a_json_element_evicts_exactly_those_keys_and_does_not_clear()
    {
        Observer().OnNext(Carrying(Peer, Json("""["a","b"]""")));

        _log.Should().Equal("evict:a", "evict:b");
    }

    [Fact]
    public void A_list_with_a_key_that_cannot_be_decoded_clears_and_loses_no_removal()
    {
        // A lone surrogate is valid JSON text, and a JSON string that holds one cannot be read as a .NET string.
        var formatter = new CacheEventFormatter();
        var wire = Encoding.UTF8.GetString(formatter.Encode(Carrying(Peer, TwoKeys)).Span);
        wire.Should().Contain("\"b\"");
        var decoded = formatter.Decode(Encoding.UTF8.GetBytes(wire.Replace("\"b\"", "\"\\uD800\"", StringComparison.Ordinal)))!;
        var subject = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        subject.Subscribe(Observer());

        subject.OnNext(decoded);

        _log.Should().Equal("clear");
    }

    [Fact]
    public void A_topic_invalidation_without_the_property_clears()
    {
        Observer().OnNext(Invalidated(Peer, properties: null));
        Observer().OnNext(Invalidated(Peer, new Dictionary<string, object?> { ["_other_"] = TwoKeys }));

        _log.Should().Equal("clear", "clear");
    }

    [Fact]
    public void An_empty_list_clears()
    {
        Observer().OnNext(Carrying(Peer, Array.Empty<string>()));
        Observer().OnNext(Carrying(Peer, Json("[]")));

        _log.Should().Equal("clear", "clear");
    }

    [Theory]
    [InlineData("""["a",1]""")]
    [InlineData("""["a",null]""")]
    [InlineData("""["a",""]""")]
    [InlineData("""["a",["b"]]""")]
    [InlineData("\"a\"")]
    [InlineData("""{"0":"a"}""")]
    [InlineData("42")]
    [InlineData("null")]
    public void A_json_value_that_is_not_a_list_of_keys_clears_and_evicts_nothing(string json)
    {
        Observer().OnNext(Carrying(Peer, Json(json)));

        _log.Should().Equal("clear");
    }

    [Fact]
    public void A_value_of_another_shape_clears_and_evicts_nothing()
    {
        Observer().OnNext(Carrying(Peer, "a"));
        Observer().OnNext(Carrying(Peer, 42));
        Observer().OnNext(Carrying(Peer, new object?[] { "a", 1 }));
        Observer().OnNext(Carrying(Peer, new[] { "a", string.Empty }));
        Observer().OnNext(Carrying(Peer, new string?[] { "a", null }));
        Observer().OnNext(Carrying(Peer, null));

        _log.Should().Equal(Enumerable.Repeat("clear", 6));
    }

    [Fact]
    public void An_event_of_this_source_does_nothing()
    {
        Observer().OnNext(Carrying(Own, TwoKeys));
        Observer().OnNext(Invalidated(Own, properties: null));

        _log.Should().BeEmpty();
    }

    [Fact]
    public void A_removal_evicts_its_key_whatever_else_it_carries()
    {
        var removed = new CacheEvent
        {
            Id = "1",
            Source = Peer,
            Type = KnownEventTypes.CacheRemoved,
            Data = new CacheEventData("k", new Dictionary<string, object?> { [RemovalMerger.KeysProperty] = TwoKeys }),
        };

        Observer().OnNext(removed);

        _log.Should().Equal("evict:k");
    }

    [Fact]
    public void A_removal_whose_cause_cannot_be_read_evicts_its_key()
    {
        var removed = new CacheEvent
        {
            Id = "1",
            Source = Peer,
            Type = KnownEventTypes.CacheRemoved,
            Data = new CacheEventData("k", new Dictionary<string, object?> { [KnownFieldNames.CauseKey] = Json("\"\\ud800\"") }),
        };
        var changes = new List<PeerChangeKinds>();

        new PeerObserver(Own, key => _log.Add($"evict:{key}"), () => _log.Add("clear"), changed: (_, change) => changes.Add(change)).OnNext(removed);

        _log.Should().Equal("evict:k");
        changes.Should().Equal(PeerChangeKinds.Removal);
    }

    [Fact]
    public void Missed_events_still_clear()
    {
        Observer().OnEventsMissed(MissedEventsReason.Lost);

        _log.Should().Equal("clear");
    }

    private static JsonElement Json(string json) => JsonElement.Parse(json);

    private static CacheEvent Carrying(Uri source, object? keys) =>
        Invalidated(source, new Dictionary<string, object?> { [RemovalMerger.KeysProperty] = keys });

    private static CacheEvent Invalidated(Uri source, IDictionary<string, object?>? properties) => new()
    {
        Id = Guid.NewGuid().ToString("N"),
        Source = source,
        Type = KnownEventTypes.TopicInvalidated,
        Data = new CacheEventData(KnownFieldNames.AllKeys, properties),
    };

    private PeerObserver Observer() => new(Own, key => _log.Add($"evict:{key}"), () => _log.Add("clear"));
}
