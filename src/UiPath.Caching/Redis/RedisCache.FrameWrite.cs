using System.Runtime.InteropServices;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The write side of the entry frame: which spec a call frames with, the frame built at the storage boundary, and the form each send takes.</summary>
internal sealed partial class RedisCache
{
    private int _reservedValueWarned;
    private int _oversizedETagWarned;
    private int _windowedFrameWarned;

    /// <summary>Whether this cache may write entry frames at all; a layered cache hands its write anchors on only then.</summary>
    internal bool EntryMetadataEnabled { get; private init; }

    internal bool FrameWritesConfigured => EntryMetadataEnabled && FrameWrites.Configured;

    /// <summary>Whether <typeparamref name="TFormat"/> is the plain or the format branch, which never frames; the JIT folds it.</summary>
    internal static bool NeverFramed<TFormat>()
        where TFormat : struct, IValueFormat =>
        typeof(TFormat) == typeof(PlainFormat) || typeof(TFormat) == typeof(ValueFormat);

    /// <summary>The bytes and TTL of one key of a send whose remainder <paramref name="left"/> and gate answer <paramref name="open"/> were read once for the attempt.</summary>
    internal static (RedisValue Bytes, TimeSpan Ttl) SendFormFor(RedisValue stored, TimeSpan left, bool open)
    {
        if (!TryReadFrame(stored, out var frame, decodeETag: false))
        {
            return (stored, left);
        }

        if (!open)
        {
            return (frame.Inner, left);
        }

        return (stored, frame.HasWindow ? Plus(left, frame.Window) : left);
    }

    /// <summary>As <see cref="SendForm(RedisValue, TimeSpan)"/>, with the gate answer read once for the attempt.</summary>
    internal static (RedisValue Bytes, TimeSpan Life) SendForm(RedisValue stored, TimeSpan life, bool open)
    {
        if (open || !TryReadFrame(stored, out var frame, decodeETag: false))
        {
            return (stored, life);
        }

        return (frame.Inner, frame.HasWindow && life != TimeSpan.MaxValue ? life - frame.Window : life);
    }

    /// <summary>The frame of <paramref name="serialized"/>: completed in place when the head fits the room before the value, which leaves the value bytes as they are, else built in a copy.</summary>
    /// <remarks>The room is the caller's claim, so it is checked against the memory itself. A room longer than the bytes before the value, or shorter than the head, takes the copy, which is right for any memory.</remarks>
    internal static RedisValue Frame(RedisValue serialized, DateTimeOffset expiration, TimeSpan window, in FrameSpec spec, int headRoom)
    {
        ReadOnlyMemory<byte> inner = serialized;
        var deadline = spec.Deadline && window <= TimeSpan.Zero;
        if (headRoom > 0 && MemoryMarshal.TryGetArray(inner, out var value) && value.Array is { } array && headRoom <= value.Offset)
        {
            var length = EntryFrame.HeadLengthOf(window, deadline, spec.Validators, spec.ETagLength);
            if (length <= headRoom)
            {
                var start = value.Offset - length;
                EntryFrame.WriteHead(array.AsSpan(start, length), expiration, window, deadline, spec.Validators, spec.ETagLength);
                return new ReadOnlyMemory<byte>(array, start, length + value.Count);
            }
        }

        return deadline
            ? EntryFrame.WriteDeadline(inner.Span, expiration, spec.Validators, spec.ETagLength)
            : EntryFrame.Write(inner.Span, expiration, window, spec.Validators, spec.ETagLength);
    }

    /// <summary>The frame a write under <paramref name="policy"/> takes: none when the option is off, the gate is closed or nothing is left to say.</summary>
    internal FrameSpec FrameFor(CachePolicy? policy, EntryValidators? validators = null)
    {
        if (!EntryMetadataEnabled || !FrameWrites.Allowed)
        {
            return default;
        }

        var etagLength = EntryFrame.MeasureETag(validators?.ETag, out var oversized);
        if (oversized)
        {
            ReportOversizedETag();
        }

        var window = FailSafeLifetimeWarning.RedisWindow(policy ?? DefaultPolicy);
        return _clientFrameClock || EntryFrame.Needed(window, validators, etagLength)
            ? new FrameSpec(window, validators) { ETagLength = etagLength, Deadline = _clientFrameClock }
            : default;
    }

    /// <summary>The stored bytes and the physical life of a relative lifetime: a frame whose expiration is now plus the lifetime, with the window added to the TTL. The given pair for no spec, a closed gate, a reserved first byte, or no expiry without a deadline spec.</summary>
    /// <param name="headRoom">The room the payload of <paramref name="serialized"/> owns before it. A head that fits is written there, so the frame shares the payload's array. Such a frame is valid only until the payload is framed again or disposed: a second frame writes its head over the first one.</param>
    internal (RedisValue Stored, TimeSpan Lifetime) Framed(RedisValue serialized, TimeSpan lifetime, in FrameSpec spec, int headRoom = 0)
    {
        if (!Frames(serialized, lifetime == TimeSpan.MaxValue, spec, out var window))
        {
            return (serialized, lifetime);
        }

        var expiration = Clock.ToDateTimeOffset(lifetime);
        return (Frame(serialized, expiration, window, spec, headRoom), Plus(lifetime, window));
    }

    /// <summary>As <see cref="Framed"/>, for a deadline: the frame expiration is <paramref name="deadline"/>, and the physical deadline adds the window.</summary>
    /// <param name="headRoom">As for <see cref="Framed"/>. A frame completed in the room is valid only until the payload is framed again or disposed.</param>
    internal (RedisValue Stored, DateTimeOffset Deadline) FramedUntil(RedisValue serialized, DateTimeOffset deadline, in FrameSpec spec, int headRoom = 0)
    {
        if (!Frames(serialized, deadline == DateTimeOffset.MaxValue, spec, out var window))
        {
            return (serialized, deadline);
        }

        var physical = deadline.UtcTicks > DateTimeOffset.MaxValue.UtcTicks - window.Ticks ? DateTimeOffset.MaxValue : deadline + window;
        return (Frame(serialized, deadline, window, spec, headRoom), physical);
    }

    /// <summary>The bytes a send takes and their life: as given while the gate is open or for bytes that are no frame; with it closed, the inner bytes and the life less the window.</summary>
    internal (RedisValue Bytes, TimeSpan Life) SendForm(RedisValue stored, TimeSpan life) => SendForm(stored, life, FrameWrites.Allowed);

    /// <summary>As <see cref="SendForm"/>, for a physical deadline.</summary>
    internal (RedisValue Bytes, DateTimeOffset Deadline) SendFormUntil(RedisValue stored, DateTimeOffset deadline)
    {
        if (FrameWrites.Allowed || !TryReadFrame(stored, out var frame, decodeETag: false))
        {
            return (stored, deadline);
        }

        return (frame.Inner, frame.HasWindow && deadline != DateTimeOffset.MaxValue ? deadline - frame.Window : deadline);
    }

    /// <summary>The send of a deadline site from one clock pair: the bytes of <see cref="SendForm"/> and the remainder of <paramref name="until"/> on both clocks, plus the window of a frame that keeps one. Null when the remainder is not positive.</summary>
    internal (RedisValue Bytes, TimeSpan Ttl)? SendFormLeft(RedisValue stored, DateTimeOffset until, in WriteAnchor anchor)
    {
        var left = anchor.Left(Clock, until);
        return left > TimeSpan.Zero ? SendFormFor(stored, left, FrameWrites.Allowed) : null;
    }

    private static TimeSpan Plus(TimeSpan life, TimeSpan window) =>
        life == TimeSpan.MaxValue || life.Ticks > TimeSpan.MaxValue.Ticks - window.Ticks ? TimeSpan.MaxValue : life + window;

    /// <summary>Whether to build a frame, asking the gate again; <paramref name="never"/> drops the window, a deadline spec frames without one, and bytes a reader would refuse inside a frame stay plain.</summary>
    private bool Frames(RedisValue serialized, bool never, in FrameSpec spec, out TimeSpan window)
    {
        window = never ? TimeSpan.Zero : spec.Window;
        if (spec.IsNone || !(spec.Deadline || EntryFrame.Needed(window, spec.Validators, spec.ETagLength)) || !FrameWrites.Allowed)
        {
            return false;
        }

        ReadOnlyMemory<byte> bytes = serialized;
        if (!bytes.IsEmpty && bytes.Span[0] is EntryFrame.Header or FormatIdRules.TombstoneId)
        {
            if (Interlocked.Exchange(ref _reservedValueWarned, 1) == 0)
            {
                LogReservedValueStoredPlain(bytes.Span[0]);
            }

            return false;
        }

        return true;
    }

    private void ReportOversizedETag()
    {
        if (Volatile.Read(ref _oversizedETagWarned) == 0 && Interlocked.Exchange(ref _oversizedETagWarned, 1) == 0)
        {
            LogOversizedETag(EntryFrame.MaxETagBytes);
        }
        else
        {
            LogOversizedETagAgain(EntryFrame.MaxETagBytes);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "An ETag exceeds the entry frame limit of {MaxBytes} UTF-8 bytes and is omitted from Redis.")]
    private partial void LogOversizedETag(int maxBytes);

    [LoggerMessage(Level = LogLevel.Debug, Message = "An ETag exceeds the entry frame limit of {MaxBytes} UTF-8 bytes and is omitted from Redis.")]
    private partial void LogOversizedETagAgain(int maxBytes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A serialized value starts with the reserved byte 0x{FirstByte:X2}, so it is stored without an entry frame: it keeps no stale window in Redis. A custom serializer whose output starts with 0x0E or 0x0F should write a format header.")]
    private partial void LogReservedValueStoredPlain(byte firstByte);
}
