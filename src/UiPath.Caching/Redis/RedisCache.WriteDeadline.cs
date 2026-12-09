namespace UiPath.Caching.Redis;

/// <summary>
/// The deadline a fill, a compare-and-swap or a stamped write carries down to its sends. The plain one is today's: the bytes as given and the
/// UTC remainder. The anchored one is the framed branch's: the send form of the bytes and the remainder on both clocks. The two
/// differ only in type, so the plain instantiation keeps the shape of today's states and the anchored one adds its 16-byte anchor.
/// </summary>
internal sealed partial class RedisCache
{
    private interface IWriteDeadline
    {
        /// <summary>The logical deadline, which a fill reports.</summary>
        DateTimeOffset At { get; }

        /// <summary>The logical life left, from one clock pair.</summary>
        TimeSpan Left(RedisCache self);

        /// <summary>The bytes and TTL of one send; null once the life left is not positive.</summary>
        (RedisValue Bytes, TimeSpan Ttl)? Send(RedisCache self, RedisValue stored);

        /// <summary>The bytes and TTL of one key of a batch whose remainder and gate answers were read once for the attempt.</summary>
        (RedisValue Bytes, TimeSpan Ttl) Form(RedisValue stored, TimeSpan left, SendGate gate);
    }

    /// <summary>Whether <typeparamref name="TDeadline"/> is today's deadline, which never reads the gate; the JIT folds it.</summary>
    private static bool NeverFramedDeadline<TDeadline>()
        where TDeadline : struct, IWriteDeadline =>
        typeof(TDeadline) == typeof(PlainWriteDeadline);

    private readonly record struct PlainWriteDeadline(DateTimeOffset At) : IWriteDeadline
    {
        public TimeSpan Left(RedisCache self) => self.RemainingOrZero(At);

        public (RedisValue Bytes, TimeSpan Ttl)? Send(RedisCache self, RedisValue stored) =>
            self.RemainingOrZero(At) is var left && left > TimeSpan.Zero ? (stored, left) : null;

        public (RedisValue Bytes, TimeSpan Ttl) Form(RedisValue stored, TimeSpan left, SendGate gate) => (stored, left);
    }

    private readonly record struct AnchoredWriteDeadline(DateTimeOffset At, WriteAnchor Anchor) : IWriteDeadline
    {
        public TimeSpan Left(RedisCache self) => Anchor.Left(self.Clock, At);

        public (RedisValue Bytes, TimeSpan Ttl)? Send(RedisCache self, RedisValue stored) => self.SendFormLeft(stored, At, Anchor);

        public (RedisValue Bytes, TimeSpan Ttl) Form(RedisValue stored, TimeSpan left, SendGate gate) => SendFormFor(stored, left, gate);
    }
}
