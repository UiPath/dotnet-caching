using System.Buffers;
using System.Text.Json;
using SerializerFoundation;
using UiPath.Caching.Broadcast;

namespace UiPath.Caching.MessagePack;

/// <summary>An event as the format id byte and a MessagePack map with integer keys (0 id, 1 type, 2 source, 3 key, 4 known properties, 5 other properties as JSON bytes); an unknown key is skipped so a later version may add one.</summary>
internal sealed class MessagePackEventFormatter : IEventFormatterProxy<ICacheEvent>
{
    private const int IdKey = 0;
    private const int TypeKey = 1;
    private const int SourceKey = 2;
    private const int KeyKey = 3;
    private const int PropertiesKey = 4;
    private const int OtherPropertiesKey = 5;

    private const int VersionProperty = 0;
    private const int ExpirationProperty = 1;
    private const int PeerExpirationProperty = 2;
    private const int MetadataProperty = 3;
    private const int PeerMetadataProperty = 4;
    private const int PeerFieldsProperty = 5;

    // The wire values of the known event types. Append only: a node on another version maps a reordered or reused value to a different type.
    private const int CacheSetType = 0;
    private const int CacheRefreshedType = 1;
    private const int CacheRemovedType = 2;
    private const int TopicInvalidatedType = 3;

    private const int StackProperties = 16;
    private const int InitialBufferBytes = 512;
    private const int MaxRetainedBufferBytes = 64 * 1024;
    private const int MaxInitialCapacity = 16;

    private const long MaxTicks = 3_155_378_975_999_999_999;

    [ThreadStatic] private static ArrayBufferWriter<byte>? ThreadBuffer;

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2696:Instance members should not write to \"static\" fields", Justification = "The static field is a per-thread ([ThreadStatic]) reusable buffer by design.")]
    public ReadOnlyMemory<byte> Encode(ICacheEvent @event)
    {
        var buffer = ThreadBuffer ??= new ArrayBufferWriter<byte>(InitialBufferBytes);
        buffer.ResetWrittenCount();
        try
        {
            Write(@event, buffer);
            // Copied: the caller hands these bytes to Redis and may hold them after this thread reuses the buffer.
            return buffer.WrittenSpan.ToArray();
        }
        finally
        {
            if (buffer.Capacity > MaxRetainedBufferBytes)
            {
                ThreadBuffer = null;
            }
        }
    }

    public ICacheEvent? Decode(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty || body.Span[0] != MessagePackFormats.Event)
        {
            return null;
        }

        var reader = new ReadOnlySpanReadBuffer(body.Span[1..]);
        var count = reader.ReadMapHeader();
        var result = new CacheEvent();
        string? key = null;
        var hasKey = false;
        Dictionary<string, object?>? properties = null;
        Dictionary<string, object?>? others = null;
        for (var i = 0; i < count; i++)
        {
            switch (reader.ReadInt32())
            {
                case IdKey:
                    result.Id = ReadId(ref reader);
                    break;
                case TypeKey:
                    result.Type = ReadType(ref reader);
                    break;
                case SourceKey:
                    result.Source = reader.ReadString() is { } text ? new Uri(text, UriKind.RelativeOrAbsolute) : null;
                    break;
                case KeyKey:
                    key = reader.ReadString();
                    hasKey = true;
                    break;
                case PropertiesKey:
                    properties = ReadKnownProperties(ref reader);
                    break;
                case OtherPropertiesKey:
                    others = ReadOtherProperties(ref reader);
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        if (properties is null)
        {
            properties = others;
        }
        else if (others is not null)
        {
            foreach (var (name, value) in others)
            {
                properties[name] = value;
            }
        }

        if (hasKey || properties is not null)
        {
            result.Data = new CacheEventData(key ?? string.Empty, properties);
        }

        return result;
    }

    public IEventSourceMatcher? CreateSourceMatcher(Uri source)
    {
        ArgumentNullException.ThrowIfNull(source);
        return SourceMatcher.Create(source);
    }

    private static void Write(ICacheEvent @event, ArrayBufferWriter<byte> buffer)
    {
        buffer.GetSpan(1)[0] = MessagePackFormats.Event;
        buffer.Advance(1);
        var writer = new BufferWriterWriteBuffer(buffer);

        var data = @event.Data;
        var properties = data?.Properties;
        Span<bool> encodedKnown = (properties?.Count ?? 0) <= StackProperties ? stackalloc bool[StackProperties] : new bool[properties!.Count];
        var (known, others) = Classify(properties, encodedKnown);

        var count = (@event.Id is null ? 0 : 1) + (@event.Type is null ? 0 : 1) + (@event.Source is null ? 0 : 1)
            + (data is null ? 0 : 1) + (properties is null ? 0 : 1) + (others > 0 ? 1 : 0);

        writer.WriteMapHeader(count);
        if (@event.Id is { } id)
        {
            writer.WriteInt32(IdKey);
            WriteId(ref writer, id);
        }

        if (@event.Type is { } type)
        {
            writer.WriteInt32(TypeKey);
            WriteType(ref writer, type);
        }

        if (@event.Source is { } source)
        {
            writer.WriteInt32(SourceKey);
            writer.WriteString(source.OriginalString);
        }

        if (data is not null)
        {
            writer.WriteInt32(KeyKey);
            writer.WriteString(data.Key);
        }

        if (properties is not null)
        {
            writer.WriteInt32(PropertiesKey);
            WriteKnownProperties(ref writer, properties, encodedKnown, known);
            if (others > 0)
            {
                writer.WriteInt32(OtherPropertiesKey);
                WriteOtherProperties(ref writer, properties, encodedKnown, others);
            }
        }

        writer.Flush();
    }

    private static (int Known, int Others) Classify(IDictionary<string, object?>? properties, Span<bool> encodedKnown)
    {
        var known = 0;
        var index = 0;
        if (properties is null)
        {
            return (0, 0);
        }

        foreach (var (name, value) in properties)
        {
            var isKnown = IsEncodedKnown(name, value);
            encodedKnown[index++] = isKnown;
            known += isKnown ? 1 : 0;
        }

        return (known, index - known);
    }

    private static void WriteType(ref BufferWriterWriteBuffer writer, string type)
    {
        var code = TypeCode(type);
        if (code >= 0)
        {
            writer.WriteInt32(code);
        }
        else
        {
            writer.WriteString(type);
        }
    }

    private static int TypeCode(string type) => type switch
    {
        KnownEventTypes.CacheSet => CacheSetType,
        KnownEventTypes.CacheRefreshed => CacheRefreshedType,
        KnownEventTypes.CacheRemoved => CacheRemovedType,
        KnownEventTypes.TopicInvalidated => TopicInvalidatedType,
        _ => -1,
    };

    private static string? TypeName(int code) => code switch
    {
        CacheSetType => KnownEventTypes.CacheSet,
        CacheRefreshedType => KnownEventTypes.CacheRefreshed,
        CacheRemovedType => KnownEventTypes.CacheRemoved,
        TopicInvalidatedType => KnownEventTypes.TopicInvalidated,
        _ => null,
    };

    private static bool IsEncodedKnown(string name, object? value) => name switch
    {
        CacheEventPropertyNames.Version => value is long,
        CacheEventPropertyNames.Expiration or CacheEventPropertyNames.PeerExpiration => value is DateTimeOffset,
        CacheEventPropertyNames.Metadata or CacheEventPropertyNames.PeerMetadata => value is IEnumerable<KeyValuePair<string, string?>>,
        CacheEventPropertyNames.PeerFields => value is IEnumerable<KeyValuePair<string, string?>> or IEnumerable<KeyValuePair<string, byte[]?>>,
        _ => false,
    };

    private static void WriteId(ref BufferWriterWriteBuffer writer, string id)
    {
        Span<char> text = stackalloc char[36];
        if (id.Length == 36 && Guid.TryParseExact(id, "D", out var guid) && guid.TryFormat(text, out _, "D") && text.SequenceEqual(id))
        {
            Span<byte> bytes = stackalloc byte[16];
            guid.TryWriteBytes(bytes);
            writer.WriteBinary(bytes);
        }
        else
        {
            writer.WriteString(id);
        }
    }

    private static string? ReadId(ref ReadOnlySpanReadBuffer reader)
    {
        if (NextType(ref reader) != MessagePackType.Binary)
        {
            return reader.ReadString();
        }

        var bytes = ReadPayload(ref reader, reader.ReadBinHeader());
        return bytes.Length == 16 ? new Guid(bytes).ToString() : throw new MessagePackSerializationException("An event id as binary is 16 bytes.");
    }

    private static string? ReadType(ref ReadOnlySpanReadBuffer reader)
    {
        if (NextType(ref reader) == MessagePackType.Integer)
        {
            var code = reader.ReadInt32();
            return TypeName(code) ?? throw new MessagePackSerializationException($"Unknown event type {code}.");
        }

        return reader.ReadString();
    }

    private static void WriteKnownProperties(ref BufferWriterWriteBuffer writer, IDictionary<string, object?> properties, scoped ReadOnlySpan<bool> encodedKnown, int count)
    {
        writer.WriteMapHeader(count);
        var index = 0;
        foreach (var (name, value) in properties)
        {
            if (!encodedKnown[index++])
            {
                continue;
            }

            switch (name)
            {
                case CacheEventPropertyNames.Version:
                    writer.WriteInt32(VersionProperty);
                    writer.WriteInt64((long)value!);
                    break;
                case CacheEventPropertyNames.Expiration:
                    writer.WriteInt32(ExpirationProperty);
                    writer.WriteInt64(((DateTimeOffset)value!).UtcTicks);
                    break;
                case CacheEventPropertyNames.PeerExpiration:
                    writer.WriteInt32(PeerExpirationProperty);
                    writer.WriteInt64(((DateTimeOffset)value!).UtcTicks);
                    break;
                case CacheEventPropertyNames.Metadata:
                    writer.WriteInt32(MetadataProperty);
                    WriteTextMap(ref writer, (IEnumerable<KeyValuePair<string, string?>>)value!);
                    break;
                case CacheEventPropertyNames.PeerMetadata:
                    writer.WriteInt32(PeerMetadataProperty);
                    WriteTextMap(ref writer, (IEnumerable<KeyValuePair<string, string?>>)value!);
                    break;
                default:
                    writer.WriteInt32(PeerFieldsProperty);
                    WritePeerFields(ref writer, value!);
                    break;
            }
        }
    }

    private static void WriteTextMap(ref BufferWriterWriteBuffer writer, IEnumerable<KeyValuePair<string, string?>> map)
    {
        writer.WriteMapHeader(map.Count());
        foreach (var (name, text) in map)
        {
            writer.WriteString(name);
            writer.WriteString(text);
        }
    }

    private static void WritePeerFields(ref BufferWriterWriteBuffer writer, object fields)
    {
        if (fields is IEnumerable<KeyValuePair<string, byte[]?>> raw)
        {
            writer.WriteMapHeader(raw.Count());
            foreach (var (name, bytes) in raw)
            {
                writer.WriteString(name);
                WriteBinaryOrNil(ref writer, bytes);
            }

            return;
        }

        var encoded = (IEnumerable<KeyValuePair<string, string?>>)fields;
        writer.WriteMapHeader(encoded.Count());
        foreach (var (name, text) in encoded)
        {
            writer.WriteString(name);
            WriteBinaryOrNil(ref writer, text is null ? null : Convert.FromBase64String(text));
        }
    }

    private static void WriteBinaryOrNil(ref BufferWriterWriteBuffer writer, byte[]? bytes)
    {
        if (bytes is null)
        {
            writer.WriteNil();
        }
        else
        {
            writer.WriteBinary(bytes);
        }
    }

    private static void WriteOtherProperties(ref BufferWriterWriteBuffer writer, IDictionary<string, object?> properties, scoped ReadOnlySpan<bool> encodedKnown, int count)
    {
        writer.WriteMapHeader(count);
        var index = 0;
        foreach (var (name, value) in properties)
        {
            if (encodedKnown[index++])
            {
                continue;
            }

            writer.WriteString(name);
            WriteBinaryOrNil(ref writer, value is null ? null : JsonSerializer.SerializeToUtf8Bytes(value));
        }
    }

    private static Dictionary<string, object?> ReadKnownProperties(ref ReadOnlySpanReadBuffer reader)
    {
        var count = reader.ReadMapHeader();
        var properties = new Dictionary<string, object?>(Math.Min(count, MaxInitialCapacity));
        for (var i = 0; i < count; i++)
        {
            switch (reader.ReadInt32())
            {
                case VersionProperty:
                    properties[CacheEventPropertyNames.Version] = reader.ReadInt64();
                    break;
                case ExpirationProperty:
                    properties[CacheEventPropertyNames.Expiration] = ReadInstant(ref reader);
                    break;
                case PeerExpirationProperty:
                    properties[CacheEventPropertyNames.PeerExpiration] = ReadInstant(ref reader);
                    break;
                case MetadataProperty:
                    properties[CacheEventPropertyNames.Metadata] = ReadTextMap(ref reader);
                    break;
                case PeerMetadataProperty:
                    properties[CacheEventPropertyNames.PeerMetadata] = ReadTextMap(ref reader);
                    break;
                case PeerFieldsProperty:
                    properties[CacheEventPropertyNames.PeerFields] = ReadPeerFields(ref reader);
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        return properties;
    }

    private static DateTimeOffset ReadInstant(ref ReadOnlySpanReadBuffer reader)
    {
        var ticks = reader.ReadInt64();
        if (ticks is < 0 or > MaxTicks)
        {
            throw new MessagePackSerializationException("An expiry outside the range of a date.");
        }

        return new DateTimeOffset(ticks, TimeSpan.Zero);
    }

    private static Dictionary<string, string?>? ReadTextMap(ref ReadOnlySpanReadBuffer reader)
    {
        if (reader.TryReadNil())
        {
            return null;
        }

        var count = reader.ReadMapHeader();
        var map = new Dictionary<string, string?>(Math.Min(count, MaxInitialCapacity));
        for (var i = 0; i < count; i++)
        {
            map[reader.ReadString() ?? throw new MessagePackSerializationException("A map key is not null.")] = reader.ReadString();
        }

        return map;
    }

    private static Dictionary<string, byte[]?>? ReadPeerFields(ref ReadOnlySpanReadBuffer reader)
    {
        if (reader.TryReadNil())
        {
            return null;
        }

        var count = reader.ReadMapHeader();
        var map = new Dictionary<string, byte[]?>(Math.Min(count, MaxInitialCapacity));
        for (var i = 0; i < count; i++)
        {
            var name = reader.ReadString() ?? throw new MessagePackSerializationException("A map key is not null.");
            map[name] = reader.TryReadNil() ? null : reader.ReadBinary();
        }

        return map;
    }

    private static Dictionary<string, object?> ReadOtherProperties(ref ReadOnlySpanReadBuffer reader)
    {
        var count = reader.ReadMapHeader();
        var map = new Dictionary<string, object?>(Math.Min(count, MaxInitialCapacity));
        for (var i = 0; i < count; i++)
        {
            var name = reader.ReadString() ?? throw new MessagePackSerializationException("A property name is not null.");
            map[name] = reader.TryReadNil() ? null : JsonSerializer.Deserialize<JsonElement>(ReadPayload(ref reader, reader.ReadBinHeader()));
        }

        return map;
    }

    private static MessagePackType NextType(ref ReadOnlySpanReadBuffer reader) =>
        reader.TryPeek(out var code) ? MessagePackCode.ToMessagePackType(code) : MessagePackType.Unknown;

    private static ReadOnlySpan<byte> ReadPayload(ref ReadOnlySpanReadBuffer reader, int length)
    {
        if (!reader.TryGetSpan(length, out var span))
        {
            throw new MessagePackSerializationException("The body ends inside a value.");
        }

        reader.Advance(length);
        return span[..length];
    }

    /// <summary>Finds the source in the top-level map and compares its text with one source's, allocating nothing.</summary>
    private sealed class SourceMatcher : IEventSourceMatcher
    {
        private readonly byte[][] _texts;

        private SourceMatcher(byte[][] texts) => _texts = texts;

        public static SourceMatcher? Create(Uri source)
        {
            var normalized = source.IsAbsoluteUri ? source.GetComponents(UriComponents.AbsoluteUri, UriFormat.SafeUnescaped) : source.OriginalString;
            string[] candidates = normalized == source.OriginalString ? [normalized] : [source.OriginalString, normalized];
            var texts = new List<byte[]>(candidates.Length);
            foreach (var text in candidates)
            {
                if (text.Length > 0 && IsSame(text, source))
                {
                    texts.Add(System.Text.Encoding.UTF8.GetBytes(text));
                }
            }

            return texts.Count == 0 ? null : new SourceMatcher([.. texts]);
        }

        /// <summary>True when the body is a map whose source key, present once, is a string equal to one of the texts; any other shape is not this source's.</summary>
        public bool IsFromSource(ReadOnlyMemory<byte> payload)
        {
            if (payload.IsEmpty || payload.Span[0] != MessagePackFormats.Event)
            {
                return false;
            }

            try
            {
                var reader = new ReadOnlySpanReadBuffer(payload.Span[1..]);
                var matched = false;
                for (var count = reader.ReadMapHeader(); count > 0; count--)
                {
                    if (reader.ReadInt32() != SourceKey)
                    {
                        reader.Skip();
                    }
                    else if (matched || NextType(ref reader) != MessagePackType.String || !Matches(ReadPayload(ref reader, reader.ReadStringHeader())))
                    {
                        // A second source key would win the decode, so it is read past only to say no.
                        return false;
                    }
                    else
                    {
                        matched = true;
                    }
                }

                return matched && reader.BytesRemaining == 0;
            }
            // Malformed input of any kind is not this source's: the decode and its drop handling take it from here.
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return false;
            }
        }

        private static bool IsSame(string text, Uri source)
        {
            try
            {
                return new CacheEvent { Source = new Uri(text, UriKind.RelativeOrAbsolute) }.SameSource(source);
            }
            catch (Exception ex) when (ex is FormatException or ArgumentException or InvalidOperationException)
            {
                return false;
            }
        }

        private bool Matches(ReadOnlySpan<byte> text)
        {
            foreach (var candidate in _texts)
            {
                if (text.SequenceEqual(candidate))
                {
                    return true;
                }
            }

            return false;
        }
    }
}
