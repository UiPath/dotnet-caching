using System.Buffers;
using System.Text.Json;

namespace UiPath.Caching.Serialization;

/// <summary>The default proxy's JSON behind a format header: the payload is the bytes <see cref="SystemJsonByteSerializerProxy"/> writes for the same value and options.</summary>
internal sealed class JsonCacheValueSerializer(JsonSerializerOptions? options) : ICacheValueSerializer
{
    private readonly JsonSerializerOptions _options = options ?? JsonSerializerOptions.Default;

    public IReadOnlyList<int> FormatIds { get; } = [CacheValueFormats.Json];

    public int Serialize<T>(T value, IBufferWriter<byte> target)
    {
        using var writer = new Utf8JsonWriter(target, PooledJsonWriter.WriterOptions(_options));
        JsonSerializer.Serialize<object?>(writer, value, _options);
        writer.Flush();
        return CacheValueFormats.Json;
    }

    public T? Deserialize<T>(int formatId, ReadOnlySequence<byte> source)
    {
        if (formatId != CacheValueFormats.Json)
        {
            throw new InvalidOperationException($"The JSON serializer does not own format id 0x{formatId:X2}.");
        }

        if (source.IsSingleSegment)
        {
            return JsonSerializer.Deserialize<T>(source.FirstSpan, _options);
        }

        var reader = new Utf8JsonReader(source, new JsonReaderOptions
        {
            AllowTrailingCommas = _options.AllowTrailingCommas,
            CommentHandling = _options.ReadCommentHandling,
            MaxDepth = _options.MaxDepth,
        });
        var value = JsonSerializer.Deserialize<T>(ref reader, _options);

        // The span overload refuses content after the value; a value split over segments must too.
        if (reader.Read())
        {
            throw new JsonException("A JSON value split over segments has content after it.");
        }

        return value;
    }
}
