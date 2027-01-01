using System.Threading.Channels;

namespace UiPath.Caching.Broadcast.Redis;

public class RedisStreamsTopicOptions
{
    internal static readonly TimeSpan DefaultPollInterval = TimeSpan.FromMilliseconds(250);
    internal static readonly TimeSpan DefaultNotifiedPollInterval = TimeSpan.FromSeconds(1);
    internal static readonly TimeSpan DefaultIdlePollInterval = TimeSpan.FromSeconds(5);

    // Zero, not a few milliseconds: a short Task.Delay lasts the platform timer's tick (about 15 ms on Windows), which would
    // hold every doorbell in a burst that long. One doorbell in flight at a time bounds the rate without a timer.
    internal static readonly TimeSpan DefaultNotifyMinInterval = TimeSpan.Zero;

    // Past this a doorbell stops being prompt: a change reaches the other nodes no faster than the poll would bring it.
    internal static readonly TimeSpan MaxNotifyMinInterval = TimeSpan.FromSeconds(1);

    private TimeSpan? _pollInterval;

    /// <summary>Enables or disables the Redis Streams topic provider for the whole app; per-topic overrides are ignored.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Entries kept on the stream (<c>XADD MAXLEN ~</c>); <c>null</c> never trims.</summary>
    public long? MaxLength { get; set; } = 32_768;

    public long? Limit { get; set; } = 1_024;

    /// <summary>Entries one <c>XREADGROUP</c> asks for; a full batch's reply must arrive well within the connection's timeout.</summary>
    public int PollBatchSize { get; set; } = 1024;

    /// <summary>Reads with <c>NOACK</c> and sends no <c>XACK</c>, so no pending list grows; a read that fails after Redis may have delivered it is reported as missed events.</summary>
    public bool AutoAck { get; set; }

    public string FieldName { get; set; } = "event";

    /// <summary>Poll cadence, 250 ms unless set; setting it, even to 250 ms, also makes it the cadence while the doorbell is live unless <see cref="NotifiedPollInterval"/> is set. Every poll wait, also the longer ones while the doorbell is live, lasts a random 80 to 100% of its interval, so that the readers of many nodes do not all read at once.</summary>
    public TimeSpan PollInterval
    {
        get => _pollInterval ?? DefaultPollInterval;
        set => _pollInterval = value;
    }

    /// <summary>Poll cadence while the doorbell subscription is live; <c>null</c> is 1 s, or <see cref="PollInterval"/> when that was set. Must be at least <see cref="PollInterval"/>.</summary>
    public TimeSpan? NotifiedPollInterval { get; set; }

    /// <summary>Longest poll wait on a stream that stays idle while the doorbell subscription is live. <c>null</c> is 5 s when the live cadence is longer than <see cref="PollInterval"/>, and no back-off when the two are equal. Each wait that ends with no doorbell and no entry of another node doubles the next one, from <see cref="NotifiedPollInterval"/> up to this value; a doorbell or an entry of another node brings the wait back to <see cref="NotifiedPollInterval"/>. A value at or below <see cref="NotifiedPollInterval"/> keeps one cadence. The wait never exceeds half of <c>RedisCacheOptions.FormatNegotiation.LivenessWindow</c>, so the node list keeps seeing the reader. It is also the least time between two timed checks of the group's position with <c>XINFO GROUPS</c> while the doorbell is live, on a busy stream too.</summary>
    public TimeSpan? IdlePollInterval { get; set; }

    /// <summary>Spaces the reads of the stream that doorbells cause: from the start of one read to the next passes a random 80 to 100% of this value, so that the readers of many nodes do not all read at once; <c>null</c> or zero reads at once. The doorbells that arrive sooner cause one read when the time has passed. A read that returns a full batch is followed at once. At most <see cref="NotifiedPollInterval"/>, or its default when unset. Keep it unset where a stale entry is wrong, such as permissions: this node can serve the old value for up to that long.</summary>
    public TimeSpan? MinReadInterval { get; set; }

    public IRedisStreamKeyStrategy? RedisStreamKeyStrategy { get; set; }

    public int ConsumerCapacity { get; set; } = 2048;

    public BoundedChannelFullMode FullMode { get; set; } = BoundedChannelFullMode.Wait;

    public TimeSpan SlowObserverThreshold { get; set; } = TimeSpan.FromMilliseconds(250);

    public bool? ConnectionMonitorEnabled { get; set; }

    public bool TrackStatistics { get; set; }

    public bool MaintainerEnabled { get; set; } = true;

    public TimeSpan MaintainerCheckInterval { get; set; } = TimeSpan.FromMinutes(30);

    public TimeSpan MaintainerTrimInterval { get; set; } = TimeSpan.FromHours(1);

    public TimeSpan MaintainerQuarantineInterval { get; set; } = TimeSpan.FromHours(1);

    public string? MaintainerSearchPattern { get; set; }

    public bool ProfilerEnabled { get; set; }

    public bool EmitStreamReceivedEvent { get; set; }

    /// <summary>Publishes a Pub/Sub doorbell after every <c>XADD</c> so consumers read at once instead of at the next <see cref="PollInterval"/>.</summary>
    public bool NotifyEnabled { get; set; } = true;

    /// <summary>The least time between two doorbells, zero unless set, at most 1 s. The first ring goes out at once; the rings during a doorbell fold into one more, sent as soon as the last one is answered, so one doorbell is in flight per topic and there are never more doorbells than writes. A positive value holds the next doorbell until it has passed since the last one, at the platform timer's resolution (about 15 ms on Windows). Keep zero where a stale entry is wrong, such as permissions: a positive value lets other nodes serve the old value for up to that long.</summary>
    public TimeSpan? NotifyMinInterval { get; set; }

    public IRedisChannelStrategy? NotifyChannelStrategy { get; set; }

    public string NotifyChannelName { get; set; } = StreamSuffixChannelStrategy.DefaultName;

    public bool NotifyShardedPubSub { get; set; }

    public TimeSpan? NotifySubscriberTimeout { get; set; }

    public TimeSpan? NotifySubscriberDueTime { get; set; }

    /// <summary>What happens when the server does not run Streams, found by a probe once per connection or by a refused command. App-wide: a per-topic override is ignored.</summary>
    public StreamsUnsupportedAction StreamsUnsupported { get; set; } = StreamsUnsupportedAction.PubSub;

    /// <summary>Skips the probe check that a server keeps the consumer groups of a deleted stream (Kvrocks does), which otherwise sends the topics to Pub/Sub. App-wide: a per-topic override is ignored.</summary>
    public bool UseStreamsOnQuirkServers { get; set; }

    internal bool PollIntervalSet => _pollInterval.HasValue;

    internal TimeSpan EffectiveNotifyMinInterval => NotifyMinInterval ?? DefaultNotifyMinInterval;

    internal TimeSpan EffectiveNotifiedPollInterval => NotifiedPollInterval ?? (PollIntervalSet ? PollInterval : DefaultNotifiedPollInterval);

    // Unset, the back-off runs only where the live cadence is already longer than the poll: one cadence stays one cadence.
    // A reader that waits longer than half the node list's liveness window could drop off the list while it runs.
    internal TimeSpan EffectiveIdlePollInterval
    {
        get
        {
            var idle = IdlePollInterval ?? (EffectiveNotifiedPollInterval > PollInterval ? DefaultIdlePollInterval : EffectiveNotifiedPollInterval);
            if (ReaderLivenessWindow is { } window && idle > window / 2)
            {
                return window / 2 > EffectiveNotifiedPollInterval ? window / 2 : EffectiveNotifiedPollInterval;
            }

            return idle;
        }
    }

    /// <summary>The streams and groups a move in progress needs, which the maintainer leaves alone; set at registration, never bound.</summary>
    internal IStreamGroupHold? GroupHold { get; set; }

    /// <summary>How long the node list counts a reader as live after its last read, from <c>RedisCacheOptions.FormatNegotiation.LivenessWindow</c>; set at registration, never bound.</summary>
    internal TimeSpan? ReaderLivenessWindow { get; set; }

    // The reflection binder writes every value-type property back, so an absent PollInterval key would read as set.
    internal void Bind(IConfiguration section)
    {
        var before = _pollInterval;
        section.Bind(this);
        if (string.IsNullOrEmpty(section[nameof(PollInterval)]))
        {
            _pollInterval = before;
        }
    }

    // The backing field, not the property: a clone of options that never set PollInterval must not read as set.
    internal RedisStreamsTopicOptions Clone() => new()
    {
        _pollInterval                = _pollInterval,
        Enabled                      = Enabled,
        MaxLength                    = MaxLength,
        Limit                        = Limit,
        PollBatchSize                = PollBatchSize,
        AutoAck                      = AutoAck,
        FieldName                    = FieldName,
        NotifiedPollInterval         = NotifiedPollInterval,
        IdlePollInterval             = IdlePollInterval,
        MinReadInterval              = MinReadInterval,
        RedisStreamKeyStrategy       = RedisStreamKeyStrategy,
        ConsumerCapacity             = ConsumerCapacity,
        FullMode                     = FullMode,
        SlowObserverThreshold        = SlowObserverThreshold,
        ConnectionMonitorEnabled     = ConnectionMonitorEnabled,
        TrackStatistics              = TrackStatistics,
        MaintainerEnabled            = MaintainerEnabled,
        MaintainerCheckInterval      = MaintainerCheckInterval,
        MaintainerTrimInterval       = MaintainerTrimInterval,
        MaintainerQuarantineInterval = MaintainerQuarantineInterval,
        MaintainerSearchPattern      = MaintainerSearchPattern,
        ProfilerEnabled              = ProfilerEnabled,
        EmitStreamReceivedEvent      = EmitStreamReceivedEvent,
        NotifyEnabled                = NotifyEnabled,
        NotifyMinInterval            = NotifyMinInterval,
        NotifyChannelStrategy        = NotifyChannelStrategy,
        NotifyChannelName            = NotifyChannelName,
        NotifyShardedPubSub          = NotifyShardedPubSub,
        NotifySubscriberTimeout      = NotifySubscriberTimeout,
        NotifySubscriberDueTime      = NotifySubscriberDueTime,
        StreamsUnsupported           = StreamsUnsupported,
        UseStreamsOnQuirkServers     = UseStreamsOnQuirkServers,
        GroupHold                    = GroupHold,
        ReaderLivenessWindow         = ReaderLivenessWindow,
    };
}
