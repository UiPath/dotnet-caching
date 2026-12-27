namespace UiPath.Caching.Redis;

/// <summary>What the caller knows about a key's remaining life when it interprets a value.</summary>
internal readonly struct KeyLife : IEquatable<KeyLife>
{
    private const byte LateKind = 1;
    private const byte AnchoredKind = 2;
    private const byte JudgedKind = 3;
    private const byte EmbeddedKind = 4;
    private const byte ClientKind = 5;
    private const byte CarriedKind = 6;

    private readonly long _ticks;
    private readonly long _sentAt;
    private readonly byte _kind;
    private readonly bool _bounded;

    private KeyLife(byte kind, long ticks, long sentAt, bool bounded)
    {
        _kind = kind;
        _ticks = ticks;
        _sentAt = sentAt;
        _bounded = bounded;
    }

    /// <summary>A value-only read: a frame with a window is not judged by this read, which asks for another.</summary>
    public static KeyLife Unknown => default;

    /// <summary>The value came from a judged read, which judged it from its own send and dropped the deadline.</summary>
    public static KeyLife Judged { get; } = new(JudgedKind, 0, 0, false);

    /// <summary>A point read with no local tier judges freshness by the deadline in the frame.</summary>
    public static KeyLife Embedded { get; } = new(EmbeddedKind, 0, 0, false);

    /// <summary>A read under <c>FrameClock.Client</c>: the frame's own expiration on this node's clock judges it, and the Never sentinel is a miss.</summary>
    public static KeyLife Client { get; } = new(ClientKind, 0, 0, false);

    /// <summary>An entry read under <c>FrameClock.Client</c> that sent one GET: a frame that carries the key's deadline is judged by it on this node's clock, the Never sentinel included; any other frame asks for another read.</summary>
    public static KeyLife Carried { get; } = new(CarriedKind, 0, 0, false);

    public bool IsLate => _kind == LateKind;

    public bool IsAnchored => _kind == AnchoredKind;

    public bool IsJudged => _kind == JudgedKind;

    public bool IsEmbedded => _kind == EmbeddedKind;

    public bool IsClient => _kind == ClientKind;

    public bool IsCarried => _kind == CarriedKind;

    /// <summary>Whether a one-GET entry read was answered: by the frame's own deadline, or by the PTTL that followed. False for the default a refused read leaves.</summary>
    public bool IsCarriedOrLate => _kind is CarriedKind or LateKind;

    /// <summary>The deadline of a late read; null for a key without a TTL.</summary>
    public DateTimeOffset? Deadline => IsLate && _bounded ? new DateTimeOffset(_ticks, TimeSpan.Zero) : null;

    /// <summary>A read that added the TTL to its own clock on receipt; <see cref="DateTimeOffset.MaxValue"/> or null is no TTL.</summary>
    public static KeyLife Late(DateTimeOffset? deadline) =>
        deadline is { } at && at != DateTimeOffset.MaxValue ? new(LateKind, at.UtcTicks, 0, true) : new(LateKind, 0, 0, false);

    /// <summary>An anchored atomic read: the TTL of the same atomic step, and the timestamp taken before the send; null is no TTL.</summary>
    public static KeyLife Of(TimeSpan? timeToLive, long sentAt) => new(AnchoredKind, timeToLive?.Ticks ?? 0, sentAt, timeToLive.HasValue);

    /// <summary>The TTL less the time since the send, on the monotonic clock; null for a key without a TTL or a read that is not anchored.</summary>
    public TimeSpan? Remaining(TimeProvider clock) => Remaining(clock, out _);

    /// <summary>As <see cref="Remaining(TimeProvider)"/>; <paramref name="judgedAt"/> is the timestamp the time since the send was measured to.</summary>
    public TimeSpan? Remaining(TimeProvider clock, out long judgedAt)
    {
        judgedAt = 0;
        if (!IsAnchored || !_bounded)
        {
            return null;
        }

        judgedAt = clock.GetTimestamp();
        return TimeSpan.FromTicks(_ticks) - clock.GetElapsedTime(_sentAt, judgedAt);
    }

    /// <summary>Typed, so a pipeline that compares the default of an anchored read does not box it.</summary>
    public bool Equals(KeyLife other) =>
        _kind == other._kind && _ticks == other._ticks && _sentAt == other._sentAt && _bounded == other._bounded;

    public override bool Equals(object? obj) => obj is KeyLife other && Equals(other);

    public override int GetHashCode() => HashCode.Combine(_kind, _ticks, _sentAt, _bounded);
}
