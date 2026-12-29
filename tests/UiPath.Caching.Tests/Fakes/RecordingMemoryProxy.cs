namespace UiPath.Caching.Tests.Fakes;

/// <summary>A JSON memory serializer that records what each read is given.</summary>
public sealed class RecordingMemoryProxy : IMemorySerializerProxy
{
    private readonly SystemJsonByteSerializerProxy _json = new();

    public int ArrayReads { get; private set; }

    public int MemoryReads { get; private set; }

    public byte[]? LastArray { get; private set; }

    public ReadOnlyMemory<byte> LastMemory { get; private set; }

    public Exception? Failure { get; init; }

    public byte[]? Serialize(object? value) => _json.Serialize(value);

    public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) => _json.SerializeToMemory(value);

    public T? Deserialize<T>(byte[]? value)
    {
        ArrayReads++;
        LastArray = value;
        return Failure is null ? _json.Deserialize<T>(value) : throw Failure;
    }

    public T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value)
    {
        MemoryReads++;
        LastMemory = value;
        return Failure is null ? _json.DeserializeFromMemory<T>(value) : throw Failure;
    }

    public bool TryDeserialize<T>(string? value, out T? result) => _json.TryDeserialize(value, out result);

    public bool TryDeserialize<T>(object? value, out T? result) => _json.TryDeserialize(value, out result);
}
