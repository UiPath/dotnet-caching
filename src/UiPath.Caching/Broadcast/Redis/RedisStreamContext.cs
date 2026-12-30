namespace UiPath.Caching.Broadcast.Redis;

/// <param name="PositionCheckInterval">The least time between two timed checks of the group's position while the doorbell is live; <c>null</c>, or less than <paramref name="PollInterval"/>, is <paramref name="PollInterval"/>.</param>
internal sealed record RedisStreamContext(
    RedisKey Topic,
    RedisValue FieldName,
    RedisValue ConsumerName,
    RedisValue ConsumerGroup,
    Uri SourceUri,
    int PollBatchSize,
    TimeSpan PollInterval,
    bool ProfilerEnabled,
    bool EmitStreamReceivedEvent,
    bool AutoAck = false,
    long? MaxLength = null,
    TimeSpan? PositionCheckInterval = null
);
