using StackExchange.Redis;
using UiPath.Caching.Tests.Telemetry;
namespace UiPath.Caching.Tests;
public class MetricExtensionsTests
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    [Theory]
    [InlineData(null, "RedisValue.Null surfaces as a null string")]
    [InlineData("", "an empty value has no separator")]
    [InlineData("12345", "a value without '-' has no separator")]
    [InlineData("12345-", "the sequence is empty when '-' is the last character")]
    [InlineData("abc-123", "the timestamp half doesn't parse as long")]
    [InlineData("123-abc", "the sequence half doesn't parse as long")]
    public void GetStreamIdFromRedisValue_returns_Invalid_for_malformed_inputs(string? value, string because)
    {
        var redisValue = value is null ? RedisValue.Null : new RedisValue(value);

        var streamId = redisValue.GetStreamIdFromRedisValue();

        streamId.Should().Be(StreamId.Invalid, because);
    }

    [Fact]
    public void TrackTopicMetric_records_a_zero_value_when_stream_id_is_malformed()
    {
        var topic = _fixture.Create<string>();
        var malformed = new RedisValue("not-a-stream-id-at-all");
        var telemetry = new RecordingTelemetryProvider();

        telemetry.TrackTopicWriteMetric(topic, malformed);

        var writeTopicMetricName = Metrics.GetWriteTopicMetricName(topic);
        telemetry.Metrics.Should().ContainSingle(m =>
            m.Name == writeTopicMetricName &&
            Math.Abs(m.Value) < 1e-9 &&
            m.Properties != null &&
            m.Properties.Count == 1 &&
            m.Properties[Metrics.TopicName] == topic);
    }

    [Fact]
    public void A_topic_metric_carries_the_Transport_tag_only_when_one_is_given()
    {
        var telemetry = new RecordingTelemetryProvider();

        telemetry.TrackTopicWriteMetric("orders", "5-7", Metrics.TransportStreams);
        telemetry.TrackTopicReadMetric("orders", "bad", Metrics.TransportPubSub);
        telemetry.TrackTopicReadMetric("orders", "5-7");

        telemetry.Metrics.Select(m => m.Properties!.GetValueOrDefault(Metrics.Transport)).Should().Equal(Metrics.TransportStreams, Metrics.TransportPubSub, null);
    }

    [Fact]
    public void A_topic_metric_carries_the_topic_and_the_transport_only()
    {
        var telemetry = new RecordingTelemetryProvider();

        telemetry.TrackTopicWriteMetric("orders", "5-7", Metrics.TransportStreams);
        telemetry.TrackTopicReadMetric("orders", "bad", Metrics.TransportPubSub);

        telemetry.Metrics.Should().OnlyContain(m => m.Properties!.Count == 2 && m.Properties.ContainsKey(Metrics.TopicName) && m.Properties.ContainsKey(Metrics.Transport));
    }

    [Fact]
    public void TrackReadWriteTopicMetric()
    {
        var topic = _fixture.Create<string>();
        var timestamp = _fixture.Create<long>();
        var sequence = _fixture.Create<long>();
        var streamIdValue = new RedisValue($"{timestamp}-{sequence}");
        var telemetry = new RecordingTelemetryProvider();

        telemetry.TrackTopicWriteMetric(topic, streamIdValue);
        telemetry.TrackTopicReadMetric(topic, streamIdValue);

        var writeTopicMetricName = Metrics.GetWriteTopicMetricName(topic);
        var readTopicMetricName = Metrics.GetReadTopicMetricName(topic);

        var streamId = streamIdValue.GetStreamIdFromRedisValue();
        telemetry.Metrics.Should().ContainSingle(m =>
            m.Name == writeTopicMetricName &&
            Math.Abs(m.Value - streamId.Timestamp) < 1e-9 &&
            m.Properties != null &&
            m.Properties.Count == 1 &&
            m.Properties[Metrics.TopicName] == topic);
        telemetry.Metrics.Should().ContainSingle(m =>
            m.Name == readTopicMetricName &&
            Math.Abs(m.Value - streamId.Timestamp) < 1e-9 &&
            m.Properties != null &&
            m.Properties.Count == 1 &&
            m.Properties[Metrics.TopicName] == topic);
    }
}
