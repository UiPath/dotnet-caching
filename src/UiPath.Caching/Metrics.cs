using System.Collections.Concurrent;

namespace UiPath.Caching;
public static class Metrics
{
    public const string Prefix = "Caching.Stats.";
    public const string Stream = Prefix + "Stream";
    public const string StreamGroup = Prefix + "StreamGroup";
#pragma warning disable S1133 // removing an [Obsolete] public member is a breaking change for consumers
    [Obsolete("No longer sent. Use StreamGroupConsumersMaxIdle and StreamGroupConsumersPending.")]
    public const string StreamConsumer = Prefix + "StreamConsumer";
#pragma warning restore S1133
    public const string StreamLength = Stream + ".Length";
    public const string StreamConsumerGroupCount = Stream + ".ConsumerGroupCount";
    public const string StreamRadixTreeKeys = Stream + ".RadixTreeKeys";
    public const string StreamRadixTreeNodes = Stream + ".RadixTreeNodes";
    public const string StreamGroupLag = StreamGroup + ".Lag";
    public const string StreamGroupPendingMessageCount = StreamGroup + ".PendingMessageCount";
    public const string StreamGroupEntriesRead = StreamGroup + ".EntriesRead";
    public const string StreamGroupConsumerCount = StreamGroup + ".ConsumerCount";
    public const string StreamGroupLastDeliveredAge = StreamGroup + ".LastDeliveredAge";
    public const string StreamGroupConsumersMaxIdle = StreamGroup + ".ConsumersMaxIdle";
    public const string StreamGroupConsumersPending = StreamGroup + ".ConsumersPending";
    public const string DepartedGroupDeleted = Prefix + "DepartedGroupDeleted";
    public const string RedisClient = Prefix + "RedisClient";
    public const string MemoryCache = Prefix + "MemoryCache";
    public const string RedisProfilerSessions = Prefix + "RedisProfilerSessions";
    public const string Topic = Prefix + $"{nameof(Topic)}.";
    public const string Write = $".{nameof(Write)}";
    public const string Read = $".{nameof(Read)}";
    public const string MessageId = $".{nameof(MessageId)}";

    public const string FormatEffective = "uipath.caching.format.effective";
    public const string FormatFallback = "uipath.caching.format.fallback";
    public const string FormatViewAge = "uipath.caching.format.view.age";
    public const string FormatNodes = "uipath.caching.format.nodes";
    public const string FormatBlockers = Prefix + "FormatBlockers";

    public const string FormatSweep = "uipath.caching.format.sweep";
    public const string FormatInventory = "uipath.caching.format.inventory";

    public const string SerializerRead = "uipath.caching.serializer.read";
    public const string SerializerWrite = "uipath.caching.serializer.write";
    public const string SerializerRewrite = "uipath.caching.serializer.rewrite";

    public const string TopicName = nameof(TopicName);
    public const string SequenceNumber = nameof(SequenceNumber);
    public const string Invalid = nameof(Invalid);

    /// <summary>The tag naming what a topic's events travel over: <see cref="TransportStreams"/>, <see cref="TransportPubSub"/> or <see cref="TransportOff"/>.</summary>
    public const string Transport = nameof(Transport);
    public const string TransportStreams = "streams";
    public const string TransportPubSub = "pubsub";
    public const string TransportOff = "off";

    /// <summary>Tracked once when a Redis Streams topic moves to another transport; its tags are <see cref="TransportFrom"/>, <see cref="TransportTo"/>, <see cref="TransportReason"/> (a category: unsupported, refused, switch_failed or error) and <see cref="TransportReasonDetail"/> (free text, not a counter tag; push-only providers still receive it).</summary>
    public const string TransportChanged = Prefix + nameof(TransportChanged);
    public const string TransportFrom = "From";
    public const string TransportTo = "To";
    public const string TransportReason = "Reason";
    public const string TransportReasonDetail = "ReasonDetail";

    private static readonly ConcurrentDictionary<string, string> TopicWriteMetricNames = new();
    private static readonly ConcurrentDictionary<string, string> TopicReadMetricNames = new();

    public static string GetWriteTopicMetricName(string topicName)
        => GetMetricName(topicName, TopicWriteMetricNames, Write);

    public static string GetReadTopicMetricName(string topicName) =>
        GetMetricName(topicName, TopicReadMetricNames, Read);

    private static string GetMetricName(string topicName, ConcurrentDictionary<string, string> metricDictionary, string operationType)
        => metricDictionary.GetOrAdd(topicName, static (tn, operation) => $"{Topic}{tn}{operation}", operationType);
}
