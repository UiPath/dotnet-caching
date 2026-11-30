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
    public const int MaxETagBytes = 1024;

    private const int WindowOffset = ExpirationOffset + sizeof(long);
    private const byte WindowFlag = 1;
    private const byte LastModifiedFlag = 2;
    private const byte ETagFlag = 4;
    private const byte AllFlags = WindowFlag | LastModifiedFlag | ETagFlag;

    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly long MinUnixMilliseconds = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();
    private static readonly long MaxUnixMilliseconds = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    private EntryFrame(DateTimeOffset expiration, TimeSpan window, string? etag, DateTimeOffset? lastModified, ReadOnlyMemory<byte> inner)
    {
        Expiration = expiration;
        Window = window;
        ETag = etag;
        LastModified = lastModified;
        Inner = inner;
    }

    public bool HasWindow => Window > TimeSpan.Zero;

    public DateTimeOffset Expiration { get; }

    public TimeSpan Window { get; }

    public string? ETag { get; }

    public DateTimeOffset? LastModified { get; }

    public ReadOnlyMemory<byte> Inner { get; }

    public static bool TryRead(ReadOnlyMemory<byte> stored, out EntryFrame frame) =>
        TryRead(stored, out frame, decodeETag: true);

    public static bool TryRead(ReadOnlyMemory<byte> stored, out EntryFrame frame, bool decodeETag)
    {
        frame = default;
        var bytes = stored.Span;
        if (bytes.Length < ExpirationOffset || bytes[0] != Header || bytes[1] != Version || bytes[2] is 0 or > AllFlags)
        {
            return false;
        }

        var flags = bytes[2];
        var offset = ExpirationOffset;
        if (!TryReadWindow(bytes, flags, ref offset, out var expiration, out var window) ||
            !TryReadLastModified(bytes, flags, ref offset, out var lastModified) ||
            !TryReadETag(bytes, flags, ref offset, out var etag) ||
            StartsWithReservedHeader(bytes[offset..]))
        {
            return false;
        }

        frame = new EntryFrame(expiration, window, decodeETag ? DecodeETag(etag) : null, lastModified, stored[offset..]);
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

        info = frame.HasWindow ? new FrameInfo(frame.Inner.ToArray(), frame.Expiration, frame.Window) : new FrameInfo(frame.Inner.ToArray(), null, null);
        return true;
    }

    public static bool LooksWindowed(ReadOnlySpan<byte> firstThree) =>
        firstThree.Length >= ExpirationOffset && firstThree[0] == Header && firstThree[1] == Version && (firstThree[2] & WindowFlag) != 0;

    public static bool Needed(TimeSpan window, EntryValidators? validators) =>
        Needed(window, validators, etagLength: 0) || MeasureETag(validators?.ETag, out _) != 0;

    public static bool Needed(TimeSpan window, EntryValidators? validators, int etagLength) =>
        window > TimeSpan.Zero || validators?.LastModified is not null || etagLength != 0;

    public static byte[] Write(ReadOnlySpan<byte> inner, DateTimeOffset expiration, TimeSpan window, EntryValidators? validators) =>
        Write(inner, expiration, window, validators, MeasureETag(validators?.ETag, out _));

    public static byte[] Write(ReadOnlySpan<byte> inner, DateTimeOffset expiration, TimeSpan window, EntryValidators? validators, int etagLength)
    {
        if (StartsWithReservedHeader(inner))
        {
            throw new ArgumentException("An entry frame cannot contain a frame or tombstone header.", nameof(inner));
        }

        var lastModified = validators?.LastModified;
        var hasWindow = window > TimeSpan.Zero;
        var length = hasWindow ? HeadLength : ExpirationOffset;
        byte flags = hasWindow ? WindowFlag : (byte)0;
        if (lastModified.HasValue)
        {
            flags |= LastModifiedFlag;
            length += sizeof(long);
        }

        if (etagLength != 0)
        {
            flags |= ETagFlag;
            length += sizeof(ushort) + etagLength;
        }

        if (flags == 0)
        {
            throw new ArgumentException("An entry frame requires a window or a validator.", nameof(validators));
        }

        var result = new byte[checked(length + inner.Length)];
        var bytes = result.AsSpan();
        bytes[0] = Header;
        bytes[1] = Version;
        bytes[2] = flags;

        var offset = ExpirationOffset;
        if (hasWindow)
        {
            var milliseconds = expiration == DateTimeOffset.MaxValue ? long.MaxValue : expiration.ToUnixTimeMilliseconds();
            var seconds = (uint)Math.Clamp(window.Ticks / TimeSpan.TicksPerSecond, 1L, uint.MaxValue);
            BinaryPrimitives.WriteInt64LittleEndian(bytes[ExpirationOffset..], milliseconds);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[WindowOffset..], seconds);
            offset = HeadLength;
        }

        if (lastModified is { } modified)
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

        inner.CopyTo(bytes[offset..]);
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

        var keyBound = Math.Max(0, deadline.UtcTicks - Window.Ticks);
        return new DateTimeOffset(Math.Min(Expiration.UtcTicks, keyBound), TimeSpan.Zero);
    }

    public DateTimeOffset StaleUntil(DateTimeOffset? keyDeadline)
    {
        if (keyDeadline is not { } deadline)
        {
            return DateTimeOffset.MinValue;
        }

        var until = LogicalExpiration(deadline).UtcTicks + Window.Ticks;
        return new DateTimeOffset(Math.Min(until, deadline.UtcTicks), TimeSpan.Zero);
    }

    private static bool TryReadWindow(ReadOnlySpan<byte> bytes, byte flags, ref int offset, out DateTimeOffset expiration, out TimeSpan window)
    {
        expiration = DateTimeOffset.MaxValue;
        window = TimeSpan.Zero;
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
