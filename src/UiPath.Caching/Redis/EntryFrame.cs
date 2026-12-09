using System.Buffers.Binary;
using System.Text;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal readonly struct EntryFrame
{
    public const byte Header = FormatIdRules.FrameId;
    public const byte Version = 1;
    public const int ExpirationOffset = 3;
    public const int HeadLength = 15;
    public const int DeadlineHeadLength = ExpirationOffset + sizeof(long);
    public const int MaxETagBytes = 1024;

    private const int WindowOffset = ExpirationOffset + sizeof(long);
    private const byte WindowFlag = 1;
    private const byte LastModifiedFlag = 2;
    private const byte ETagFlag = 4;
    private const byte PreciseFlag = 8;
    // No negotiation slot of its own, unlike the precise flag: no released build reads frames without knowing this flag.
    // A build of main from before it takes such a frame for a plain value, so it must not share Redis with a client-clock node.
    private const byte DeadlineFlag = 16;
    // Written only while every node on the node list reads it (the frame-stamp advertisement). A build from before it takes such a frame for a plain value.
    private const byte StampFlag = 32;
    private const byte AllFlags = WindowFlag | LastModifiedFlag | ETagFlag | PreciseFlag | DeadlineFlag | StampFlag;
    private const int PreciseHeadLength = ExpirationOffset + 2 * sizeof(long);
    private const string ReservedInnerMessage = "An entry frame cannot contain a frame or tombstone header.";
    private const string NoFlagMessage = "An entry frame requires a window or a validator.";

    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly long MinUnixMilliseconds = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();
    private static readonly long MaxUnixMilliseconds = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    private EntryFrame(DateTimeOffset expiration, TimeSpan window, string? etag, DateTimeOffset? lastModified, ReadOnlyMemory<byte> inner, DateTimeOffset? physicalUntil, bool hasDeadline)
    {
        HasDeadline = hasDeadline;
        Expiration = expiration;
        Window = window;
        ETag = etag;
        LastModified = lastModified;
        Inner = inner;
        PhysicalUntil = physicalUntil;
    }

    public bool HasWindow => Window > TimeSpan.Zero;

    /// <summary>Whether the frame carries the key's deadline in <see cref="Expiration"/>.</summary>
    public bool HasDeadline { get; }

    public DateTimeOffset Expiration { get; }

    public TimeSpan Window { get; }

    public string? ETag { get; }

    public DateTimeOffset? LastModified { get; }

    public ReadOnlyMemory<byte> Inner { get; }

    public DateTimeOffset? PhysicalUntil { get; }

    public static bool TryRead(ReadOnlyMemory<byte> stored, out EntryFrame frame) =>
        TryRead(stored, out frame, decodeETag: true);

    public static bool TryRead(ReadOnlyMemory<byte> stored, out EntryFrame frame, bool decodeETag) =>
        TryRead(stored, out frame, decodeETag, out _);

    /// <summary>Reads the write stamp of a frame: the Unix milliseconds of the node's clock for the write, null for a frame written without one. A set is stamped as it is stored. A get-or-add or a fill is stamped when its generator started, the moment the value was read from its origin, as a removal's fence counts it. False when <paramref name="stored"/> is no frame.</summary>
    public static bool TryReadWriteStamp(ReadOnlyMemory<byte> stored, out long? stamp) =>
        TryRead(stored, out _, decodeETag: false, out stamp);

    /// <summary>The frame without its write stamp, which sits last in the head: the inner bytes when nothing else is left to say, else a copy with flag 32 and the eight bytes gone. False when <paramref name="stored"/> is no frame or carries no stamp.</summary>
    public static bool TryStripStamp(ReadOnlyMemory<byte> stored, out ReadOnlyMemory<byte> stripped)
    {
        stripped = default;
        if (!TryRead(stored, out var frame, decodeETag: false, out var stamp) || stamp is null)
        {
            return false;
        }

        var flags = (byte)(stored.Span[2] & ~StampFlag);
        if (flags == 0)
        {
            stripped = frame.Inner;
            return true;
        }

        var head = stored.Length - frame.Inner.Length - sizeof(long);
        var result = new byte[stored.Length - sizeof(long)];
        stored.Span[..head].CopyTo(result);
        result[2] = flags;
        frame.Inner.Span.CopyTo(result.AsSpan(head));
        stripped = result;
        return true;
    }

    /// <summary>Whether the first bytes are those of a frame: the header, the version and, when there, known flags.</summary>
    public static bool LooksFramed(ReadOnlySpan<byte> head) =>
        head.Length >= 2 && head[0] == Header && head[1] == Version && (head.Length == 2 || head[2] is > 0 and <= AllFlags);

    /// <summary>Splits a frame off <paramref name="stored"/>: the inner value as a copy, and the expiration and window of bit 0.</summary>
    public static bool TryUnframe(byte[] stored, out FrameInfo info)
    {
        if (!TryRead(stored, out var frame))
        {
            info = default;
            return false;
        }

        info = frame.HasWindow ? new FrameInfo(frame.Inner.ToArray(), frame.Expiration, frame.Window, frame.PhysicalUntil) : new FrameInfo(frame.Inner.ToArray(), null, null);
        return true;
    }

    public static bool LooksWindowed(ReadOnlySpan<byte> firstThree) =>
        firstThree.Length >= ExpirationOffset && firstThree[0] == Header && firstThree[1] == Version && (firstThree[2] & WindowFlag) != 0;

    /// <summary>Whether the first three bytes carry the header, the version and the deadline flag.</summary>
    public static bool LooksDeadline(ReadOnlySpan<byte> firstThree) =>
        firstThree.Length >= ExpirationOffset && firstThree[0] == Header && firstThree[1] == Version && (firstThree[2] & DeadlineFlag) != 0;

    public static bool Needed(TimeSpan window, EntryValidators? validators) =>
        Needed(window, validators, etagLength: 0) || MeasureETag(validators?.ETag, out _) != 0;

    public static bool Needed(TimeSpan window, EntryValidators? validators, int etagLength) =>
        window > TimeSpan.Zero || validators?.LastModified is not null || etagLength != 0;

    public static byte[] Write(ReadOnlySpan<byte> inner, DateTimeOffset expiration, TimeSpan window, EntryValidators? validators) =>
        Write(inner, expiration, window, validators, MeasureETag(validators?.ETag, out _));

    public static byte[] Write(ReadOnlySpan<byte> inner, DateTimeOffset expiration, TimeSpan window, EntryValidators? validators, int etagLength, long stamp = 0)
    {
        if (StartsWithReservedHeader(inner))
        {
            throw new ArgumentException(ReservedInnerMessage, nameof(inner));
        }

        var length = HeadLengthOf(window, deadline: false, validators, etagLength, stamp);
        var result = new byte[checked(length + inner.Length)];
        WriteHead(result.AsSpan(0, length), expiration, window, deadline: false, validators, etagLength, stamp);
        inner.CopyTo(result.AsSpan(length));
        return result;
    }

    /// <summary>A frame that holds the key's deadline, <see cref="DateTimeOffset.MaxValue"/> for no TTL, and the validators.</summary>
    public static byte[] WriteDeadline(ReadOnlySpan<byte> inner, DateTimeOffset expiration, EntryValidators? validators, int etagLength, long stamp = 0)
    {
        if (StartsWithReservedHeader(inner))
        {
            throw new ArgumentException(ReservedInnerMessage, nameof(inner));
        }

        var length = HeadLengthOf(TimeSpan.Zero, deadline: true, validators, etagLength, stamp);
        var result = new byte[checked(length + inner.Length)];
        WriteHead(result.AsSpan(0, length), expiration, TimeSpan.Zero, deadline: true, validators, etagLength, stamp);
        inner.CopyTo(result.AsSpan(length));
        return result;
    }

    /// <summary>The length of the head <see cref="WriteHead"/> writes. A deadline head takes no window.</summary>
    public static int HeadLengthOf(TimeSpan window, bool deadline, EntryValidators? validators, int etagLength, long stamp = 0)
    {
        var length = MeasureHead(window, deadline, validators, etagLength, stamp);
        if (length == ExpirationOffset)
        {
            throw new ArgumentException(NoFlagMessage, nameof(validators));
        }

        return length;
    }

    /// <summary>Writes the head alone into <paramref name="head"/>, which is <see cref="HeadLengthOf"/> bytes, so a writer with room before the value completes the frame without copying the value.</summary>
    public static void WriteHead(Span<byte> head, DateTimeOffset expiration, TimeSpan window, bool deadline, EntryValidators? validators, int etagLength, long stamp = 0)
    {
        var offset = ExpirationOffset;
        byte flags = 0;
        if (deadline)
        {
            flags = DeadlineFlag;
            BinaryPrimitives.WriteInt64LittleEndian(head[ExpirationOffset..], expiration == DateTimeOffset.MaxValue ? long.MaxValue : expiration.ToUnixTimeMilliseconds());
            offset = DeadlineHeadLength;
        }
        else if (window > TimeSpan.Zero)
        {
            flags = WindowFlag;
            var milliseconds = expiration == DateTimeOffset.MaxValue ? long.MaxValue : expiration.ToUnixTimeMilliseconds();
            var seconds = (uint)Math.Clamp(window.Ticks / TimeSpan.TicksPerSecond, 1L, uint.MaxValue);
            BinaryPrimitives.WriteInt64LittleEndian(head[ExpirationOffset..], milliseconds);
            BinaryPrimitives.WriteUInt32LittleEndian(head[WindowOffset..], seconds);
            offset = HeadLength;
        }

        if (validators?.LastModified is not null)
        {
            flags |= LastModifiedFlag;
        }

        if (etagLength != 0)
        {
            flags |= ETagFlag;
        }

        if (stamp != 0)
        {
            flags |= StampFlag;
        }

        head[0] = Header;
        head[1] = Version;
        head[2] = flags;
        WriteValidators(head, ref offset, validators, etagLength);
        if (stamp != 0)
        {
            BinaryPrimitives.WriteInt64LittleEndian(head[offset..], stamp);
        }
    }

    /// <summary>The longest head a write under <paramref name="spec"/> takes, which is the room to keep before its value. A write that drops the window takes a shorter one.</summary>
    public static int MaxHeadLength(in FrameSpec spec)
    {
        // Only a write without a window takes the deadline head, and the head with the window is the longer one.
        var length = MeasureHead(spec.Window, spec.Deadline && spec.Window <= TimeSpan.Zero, spec.Validators, spec.ETagLength, spec.Stamps ? 1 : 0);

        // The first three bytes alone are a head without a flag, which no write takes.
        return length == ExpirationOffset ? 0 : length;
    }

    // Precise move frames carry both original UTC deadlines. The precise-write gate admits only readers that advertise this extension.
    public static byte[] WritePrecise(ReadOnlySpan<byte> inner, DateTimeOffset freshUntil, DateTimeOffset physicalUntil)
    {
        if (StartsWithReservedHeader(inner) || physicalUntil <= freshUntil)
        {
            throw new ArgumentException("A precise frame needs an inner value and an increasing validity window.");
        }

        var result = new byte[checked(PreciseHeadLength + inner.Length)];
        result[0] = Header;
        result[1] = Version;
        result[2] = WindowFlag | PreciseFlag;
        BinaryPrimitives.WriteInt64LittleEndian(result.AsSpan(ExpirationOffset), freshUntil.UtcTicks);
        BinaryPrimitives.WriteInt64LittleEndian(result.AsSpan(WindowOffset), physicalUntil.UtcTicks);
        inner.CopyTo(result.AsSpan(PreciseHeadLength));
        return result;
    }

    public static int MeasureETag(string? etag, out bool oversized)
    {
        oversized = etag?.Length > MaxETagBytes;
        if (string.IsNullOrEmpty(etag) || oversized)
        {
            return 0;
        }

        try
        {
            var length = Utf8.GetByteCount(etag);
            oversized = length > MaxETagBytes;
            return oversized ? 0 : length;
        }
        catch (EncoderFallbackException)
        {
            // Invalid text is omitted. Keep the oversize warning if its replacement encoding also exceeds the limit.
            oversized = Encoding.UTF8.GetByteCount(etag) > MaxETagBytes;
            return 0;
        }
    }

    public DateTimeOffset LogicalExpiration(DateTimeOffset? keyDeadline)
    {
        if (!HasWindow)
        {
            return keyDeadline ?? DateTimeOffset.MaxValue;
        }

        if (keyDeadline is not { } deadline)
        {
            return DateTimeOffset.MinValue;
        }

        if (PhysicalUntil is not null)
        {
            return deadline < Expiration ? deadline : Expiration;
        }

        var keyBound = Math.Max(0, deadline.UtcTicks - Window.Ticks);
        return new DateTimeOffset(Math.Min(Expiration.UtcTicks, keyBound), TimeSpan.Zero);
    }

    public DateTimeOffset StaleUntil(DateTimeOffset? keyDeadline)
    {
        if (keyDeadline is not { } deadline)
        {
            return DateTimeOffset.MinValue;
        }

        if (PhysicalUntil is { } physical)
        {
            return physical < deadline ? physical : deadline;
        }

        var until = LogicalExpiration(deadline).UtcTicks + Window.Ticks;
        return new DateTimeOffset(Math.Min(until, deadline.UtcTicks), TimeSpan.Zero);
    }

    private static bool TryRead(ReadOnlyMemory<byte> stored, out EntryFrame frame, bool decodeETag, out long? writeStamp)
    {
        frame = default;
        writeStamp = null;
        var bytes = stored.Span;
        if (bytes.Length < ExpirationOffset || bytes[0] != Header || bytes[1] != Version || bytes[2] is 0 or > AllFlags)
        {
            return false;
        }

        var flags = bytes[2];
        var offset = ExpirationOffset;
        if (!TryReadWindow(bytes, flags, ref offset, out var expiration, out var window, out var physicalUntil) ||
            !TryReadLastModified(bytes, flags, ref offset, out var lastModified) ||
            !TryReadETag(bytes, flags, ref offset, out var etag) ||
            !TryReadStamp(bytes, flags, ref offset, out writeStamp) ||
            StartsWithReservedHeader(bytes[offset..]))
        {
            return false;
        }

        frame = new EntryFrame(expiration, window, decodeETag ? DecodeETag(etag) : null, lastModified, stored[offset..], physicalUntil, (flags & DeadlineFlag) != 0);
        return true;
    }

    // The one measure of a head. HeadLengthOf and MaxHeadLength both take it, so the room a writer keeps and the head written into it cannot drift apart.
    private static int MeasureHead(TimeSpan window, bool deadline, EntryValidators? validators, int etagLength, long stamp)
    {
        var length = ExpirationOffset;
        if (deadline)
        {
            length = DeadlineHeadLength;
        }
        else if (window > TimeSpan.Zero)
        {
            length = HeadLength;
        }

        if (validators?.LastModified is not null)
        {
            length += sizeof(long);
        }

        if (etagLength != 0)
        {
            length += sizeof(ushort) + etagLength;
        }

        return stamp == 0 ? length : length + sizeof(long);
    }

    private static void WriteValidators(Span<byte> bytes, ref int offset, EntryValidators? validators, int etagLength)
    {
        if (validators?.LastModified is { } modified)
        {
            BinaryPrimitives.WriteInt64LittleEndian(bytes[offset..], modified.ToUnixTimeMilliseconds());
            offset += sizeof(long);
        }

        if (etagLength != 0)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(bytes[offset..], (ushort)etagLength);
            offset += sizeof(ushort);
            var etag = validators?.ETag;
            Utf8.GetBytes(etag.AsSpan(), bytes.Slice(offset, etagLength));
            offset += etagLength;
        }
    }

    private static bool TryReadWindow(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out DateTimeOffset expiration, out TimeSpan window, out DateTimeOffset? physicalUntil)
    {
        expiration = DateTimeOffset.MaxValue;
        window = TimeSpan.Zero;
        physicalUntil = null;
        if ((flags & DeadlineFlag) != 0)
        {
            return TryReadDeadline(bytes, flags, ref offset, out expiration);
        }

        if ((flags & PreciseFlag) != 0)
        {
            return TryReadPrecise(bytes, flags, ref offset, out expiration, out window, out physicalUntil);
        }

        if ((flags & WindowFlag) == 0)
        {
            return true;
        }

        if (bytes.Length < HeadLength)
        {
            return false;
        }

        var seconds = BinaryPrimitives.ReadUInt32LittleEndian(bytes[WindowOffset..]);
        if (seconds == 0)
        {
            return false;
        }

        window = TimeSpan.FromTicks((long)seconds * TimeSpan.TicksPerSecond);
        var milliseconds = BinaryPrimitives.ReadInt64LittleEndian(bytes[ExpirationOffset..]);
        if (milliseconds != long.MaxValue)
        {
            // Keep the wire classification structural when a timestamp exceeds the range of DateTimeOffset.
            expiration = DateTimeOffset.FromUnixTimeMilliseconds(Math.Clamp(milliseconds, MinUnixMilliseconds, MaxUnixMilliseconds));
        }

        offset = HeadLength;
        return true;
    }

    private static bool TryReadDeadline(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out DateTimeOffset expiration)
    {
        expiration = DateTimeOffset.MaxValue;
        if ((flags & (WindowFlag | PreciseFlag)) != 0 || bytes.Length < DeadlineHeadLength)
        {
            return false;
        }

        var milliseconds = BinaryPrimitives.ReadInt64LittleEndian(bytes[ExpirationOffset..]);
        if (milliseconds != long.MaxValue)
        {
            expiration = DateTimeOffset.FromUnixTimeMilliseconds(Math.Clamp(milliseconds, MinUnixMilliseconds, MaxUnixMilliseconds));
        }

        offset = DeadlineHeadLength;
        return true;
    }

    private static bool TryReadPrecise(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out DateTimeOffset expiration, out TimeSpan window, out DateTimeOffset? physicalUntil)
    {
        expiration = default;
        window = default;
        physicalUntil = null;
        if ((flags & WindowFlag) == 0 || bytes.Length < PreciseHeadLength)
        {
            return false;
        }

        var fresh = BinaryPrimitives.ReadInt64LittleEndian(bytes[ExpirationOffset..]);
        var physical = BinaryPrimitives.ReadInt64LittleEndian(bytes[WindowOffset..]);
        if (fresh < 0 || physical <= fresh || physical > DateTimeOffset.MaxValue.UtcTicks)
        {
            return false;
        }

        expiration = new DateTimeOffset(fresh, TimeSpan.Zero);
        window = TimeSpan.FromTicks(physical - fresh);
        physicalUntil = new DateTimeOffset(physical, TimeSpan.Zero);
        offset = PreciseHeadLength;
        return true;
    }

    private static bool TryReadLastModified(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out DateTimeOffset? lastModified)
    {
        lastModified = null;
        if ((flags & LastModifiedFlag) == 0)
        {
            return true;
        }

        if (bytes.Length - offset < sizeof(long))
        {
            return false;
        }

        var milliseconds = BinaryPrimitives.ReadInt64LittleEndian(bytes[offset..]);
        if (milliseconds >= MinUnixMilliseconds && milliseconds <= MaxUnixMilliseconds)
        {
            lastModified = DateTimeOffset.FromUnixTimeMilliseconds(milliseconds);
        }

        offset += sizeof(long);
        return true;
    }

    private static bool TryReadETag(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out ReadOnlySpan<byte> etag)
    {
        etag = default;
        if ((flags & ETagFlag) == 0)
        {
            return true;
        }

        if (bytes.Length - offset < sizeof(ushort))
        {
            return false;
        }

        var length = BinaryPrimitives.ReadUInt16LittleEndian(bytes[offset..]);
        offset += sizeof(ushort);
        if (length is 0 or > MaxETagBytes || length > bytes.Length - offset)
        {
            return false;
        }

        etag = bytes.Slice(offset, length);
        offset += length;
        return true;
    }

    private static bool TryReadStamp(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out long? stamp)
    {
        stamp = null;
        if ((flags & StampFlag) == 0)
        {
            return true;
        }

        if (bytes.Length - offset < sizeof(long))
        {
            return false;
        }

        var milliseconds = BinaryPrimitives.ReadInt64LittleEndian(bytes[offset..]);
        offset += sizeof(long);
        if (milliseconds <= 0)
        {
            return false;
        }

        stamp = milliseconds;
        return true;
    }

    private static bool StartsWithReservedHeader(ReadOnlySpan<byte> inner) =>
        !inner.IsEmpty && inner[0] is Header or FormatIdRules.TombstoneId;

    private static string? DecodeETag(ReadOnlySpan<byte> etag)
    {
        if (etag.IsEmpty)
        {
            return null;
        }

        try
        {
            return Utf8.GetString(etag);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }
}
