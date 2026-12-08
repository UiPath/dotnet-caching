using System.Buffers;
using System.Text.Json;
using UiPath.Caching.Serialization;

namespace UiPath.Caching;

/// <summary>Writes JSON into an array rented from <see cref="Pool"/>. One per thread, since serializing is synchronous; a nested call takes a fresh one. A payload up to 16 KB is returned in its own exact-size array; a larger one keeps the rented array until the payload is disposed.</summary>
/// <remarks>A caller that puts a head before the payload asks for head room: that many bytes stay free before the payload, in the same array, and the payload owns them.</remarks>
internal sealed class PooledJsonWriter : IBufferWriter<byte>
{
    private const int MinimumBufferSize = 256;
    private const int DefaultMaxDepth = 64;
    private const int CopyLimit = 16 * 1024;
    private const int KeepLimit = 64 * 1024;

    [ThreadStatic]
    private static PooledJsonWriter? _cached;

    private Utf8JsonWriter? _json;
    private JsonSerializerOptions? _jsonOptions;
    private byte[] _buffer = [];
    private int _written;

    /// <summary>The shared pool; a test swaps in one that records what comes back.</summary>
    internal static ArrayPool<byte> Pool { get; set; } = ArrayPool<byte>.Shared;

    /// <summary>The bytes <see cref="JsonSerializer.SerializeToUtf8Bytes{TValue}(TValue, JsonSerializerOptions?)"/> writes for <c>(object?)value</c>: the <see cref="object"/> contract, so a converter registered for <see cref="object"/> sees every value and otherwise the runtime type picks the converter.</summary>
    public static SerializedPayload Serialize<T>(T? value, JsonSerializerOptions? options, int headRoom = 0)
    {
        var writer = _cached ?? new PooledJsonWriter();
        _cached = null;
        try
        {
            writer.Reserve(headRoom);
            var json = writer.JsonFor(options ?? JsonSerializerOptions.Default);
            JsonSerializer.Serialize<object?>(json, value, options);
            json.Flush();
            return writer.Detach(headRoom);
        }
        catch
        {
            writer.Clear();
            throw;
        }
        finally
        {
            _cached = writer;
        }
    }

    /// <summary>The bytes <paramref name="serializer"/> writes behind its format header, in the same pooled buffer type as the JSON path. <paramref name="formatIds"/> are the ids the registry validated, not the serializer's live list.</summary>
    public static SerializedPayload SerializeValue<T>(ICacheValueSerializer serializer, ReadOnlySpan<int> formatIds, T value, int headRoom = 0)
    {
        var writer = _cached ?? new PooledJsonWriter();
        _cached = null;
        try
        {
            writer.Reserve(headRoom);
            return writer.WriteWithHeader(serializer, formatIds, value, headRoom);
        }
        catch
        {
            writer.Clear();
            throw;
        }
        finally
        {
            _cached = writer;
        }
    }

    public void Advance(int count) => _written += count;

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsMemory(_written);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsSpan(_written);
    }

    /// <summary>Mirrors the writer settings <see cref="JsonSerializer"/> derives from the options, so the bytes match.</summary>
    internal static JsonWriterOptions WriterOptions(JsonSerializerOptions options) => new()
    {
        Encoder = options.Encoder,
        Indented = options.WriteIndented,
        MaxDepth = options.MaxDepth == 0 ? DefaultMaxDepth : options.MaxDepth,
        IndentCharacter = options.IndentCharacter,
        IndentSize = options.IndentSize,
        NewLine = options.NewLine,
        SkipValidation = true,
    };

    private SerializedPayload WriteWithHeader<T>(ICacheValueSerializer serializer, ReadOnlySpan<int> ids, T value, int headRoom)
    {
        if (ids.IsEmpty)
        {
            throw new InvalidOperationException($"{serializer.GetType().Name} declares no format ids.");
        }

        var headerLength = ValueHeader.Length(ids[0]);
        EnsureCapacity(headerLength);
        _written += headerLength;

        var id = serializer.Serialize(value, this);
        if (_written == headRoom + headerLength)
        {
            throw new InvalidOperationException($"{serializer.GetType().Name} wrote no bytes; a serializer must not write zero bytes.");
        }

        if (!ids.Contains(id) || ValueHeader.Length(id) != headerLength)
        {
            throw new InvalidOperationException($"{serializer.GetType().Name} returned format id 0x{id:X2}, which is not one of its FormatIds.");
        }

        ValueHeader.Write(_buffer.AsSpan(headRoom), id);
        return Detach(headRoom);
    }

    /// <summary>Starts the payload <paramref name="headRoom"/> bytes into the buffer. A write that failed left nothing behind, so the buffer is empty here.</summary>
    private void Reserve(int headRoom)
    {
        if (headRoom > 0)
        {
            EnsureCapacity(headRoom);
            _written = headRoom;
        }
    }

    private Utf8JsonWriter JsonFor(JsonSerializerOptions options)
    {
        if (_json is null || !ReferenceEquals(_jsonOptions, options))
        {
            _json = new Utf8JsonWriter(this, WriterOptions(options));
            _jsonOptions = options;
        }
        else
        {
            _json.Reset(this);
        }
        return _json;
    }

    // A small payload is copied out so the rented array goes straight back into this writer: a burst of writes in
    // flight would otherwise hold more rented arrays than the pool keeps, and each one would be a fresh allocation.
    // The head room comes along either way. The copy limit counts the payload alone, so the room moves no payload across it.
    private SerializedPayload Detach(int headRoom)
    {
        var length = _written - headRoom;
        if (length <= CopyLimit)
        {
            var copy = GC.AllocateUninitializedArray<byte>(_written);
            _buffer.AsSpan(headRoom, length).CopyTo(copy.AsSpan(headRoom));
            _written = 0;
            if (_buffer.Length > KeepLimit)
            {
                Pool.Return(_buffer);
                _buffer = [];
            }
            return headRoom == 0 ? new SerializedPayload(copy) : SerializedPayload.FromOwned(copy, headRoom);
        }

        var payload = SerializedPayload.FromRented(_buffer, headRoom, length);
        _buffer = [];
        _written = 0;
        return payload;
    }

    private void Clear()
    {
        if (_buffer.Length > 0)
        {
            Pool.Return(_buffer);
        }
        _buffer = [];
        _written = 0;
    }

    private void EnsureCapacity(int sizeHint)
    {
        var required = _written + Math.Max(sizeHint, 1);
        if (required <= _buffer.Length)
        {
            return;
        }

        var doubled = (int)Math.Min((long)_buffer.Length * 2, Array.MaxLength);
        var next = Pool.Rent(Math.Max(required, Math.Max(doubled, MinimumBufferSize)));
        _buffer.AsSpan(0, _written).CopyTo(next);
        if (_buffer.Length > 0)
        {
            Pool.Return(_buffer);
        }
        _buffer = next;
    }
}
