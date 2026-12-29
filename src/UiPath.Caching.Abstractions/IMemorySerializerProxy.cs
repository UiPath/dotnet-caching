namespace UiPath.Caching;

/// <summary>Serializer that can lend memory instead of an array. The memory is borrowed: it may alias the value and is valid only until the operation completes, so consumers must not retain it.</summary>
public interface IMemorySerializerProxy : ISerializerProxy<byte[]>
{
    ReadOnlyMemory<byte> SerializeToMemory<T>(T? value);

    /// <summary>The memory is borrowed: it is valid only until the call returns, so the result must not keep it. The default copies it into an array for <c>Deserialize</c>.</summary>
    T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value) => Deserialize<T>(value.ToArray());
}
