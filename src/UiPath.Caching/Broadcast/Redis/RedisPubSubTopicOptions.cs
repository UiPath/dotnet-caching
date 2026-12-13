using System.Threading.Channels;

namespace UiPath.Caching.Broadcast.Redis;

public class RedisPubSubTopicOptions
{
    /// <summary>Enables or disables the Redis Pub/Sub topic provider for the whole app; per-topic overrides are ignored.</summary>
    public bool Enabled { get; set; } = true;

    public IRedisChannelStrategy? RedisChannelStrategy { get; set; }

    public int ConsumerCapacity { get; set; } = 2048;

    public BoundedChannelFullMode FullMode { get; set; } = BoundedChannelFullMode.Wait;

    public TimeSpan SlowObserverThreshold { get; set; } = TimeSpan.FromMilliseconds(250);

    public bool? ConnectionMonitorEnabled { get; set; }

    public TimeSpan? SubscriberTimeout { get; set; }

    public TimeSpan? SubscriberDueTime { get; set; }

    internal RedisPubSubTopicOptions Clone() => new()
    {
        Enabled                  = Enabled,
        RedisChannelStrategy     = RedisChannelStrategy,
        ConsumerCapacity         = ConsumerCapacity,
        FullMode                 = FullMode,
        SlowObserverThreshold    = SlowObserverThreshold,
        ConnectionMonitorEnabled = ConnectionMonitorEnabled,
        SubscriberTimeout        = SubscriberTimeout,
        SubscriberDueTime        = SubscriberDueTime,
    };
}
