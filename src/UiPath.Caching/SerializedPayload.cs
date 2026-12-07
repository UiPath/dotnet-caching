using System.Buffers;
using System.Runtime.InteropServices;

namespace UiPath.Caching;

/// <summary>Serialized bytes, possibly in a pooled buffer. Dispose it exactly once, after the write that reads <see cref="Memory"/> has completed.</summary>
internal readonly struct SerializedPayload : IDisposable
{
    // Stands for an array the payload owns that came from no pool. A marker keeps the struct at its size, which every write holds across its await.
    private static readonly byte[] Unpooled = new byte[1];

    // Null for memory the caller keeps, the marker for an own array, else the rented array.
    private readonly byte[]? _owner;

    /// <summary>Memory the caller keeps; disposing does nothing.</summary>
    public SerializedPayload(ReadOnlyMemory<byte> memory)
    {
        Memory = memory;
        _owner = null;
    }

    private SerializedPayload(byte[] owner, byte[] array, int headRoom, int length)
    {
        _owner = owner;
        Memory = new ReadOnlyMemory<byte>(array, headRoom, length);
    }

    public ReadOnlyMemory<byte> Memory { get; }

    /// <summary>The count of bytes directly before <see cref="Memory"/>, in the same array, that the payload owns and nobody else reads. Zero for memory the caller keeps, whatever lies before it.</summary>
    /// <remarks>A frame completed in this room is valid only until the payload is framed again or disposed.</remarks>
    public int HeadRoom => _owner is not null && MemoryMarshal.TryGetArray(Memory, out var segment) ? segment.Offset : 0;

    public void Dispose()
    {
        if (_owner is not null && !ReferenceEquals(_owner, Unpooled))
        {
            PooledJsonWriter.Pool.Return(_owner);
        }
    }

    /// <summary>Pooled for the built-in JSON serializer itself; a subclass, like any other serializer, lends its own memory.</summary>
    /// <remarks>Only the pooled branch keeps <paramref name="headRoom"/>: memory a serializer lends has no room, since the bytes before it are not ours to write.</remarks>
    internal static SerializedPayload Serialize<T>(IMemorySerializerProxy serializer, T? value, int headRoom = 0) =>
        serializer is SystemJsonByteSerializerProxy json && json.GetType() == typeof(SystemJsonByteSerializerProxy)
            ? PooledJsonWriter.Serialize(value, json.Options, headRoom)
            : new(serializer.SerializeToMemory(value));

    internal static SerializedPayload Serialize<T>(ICacheValueSerializer serializer, ReadOnlySpan<int> formatIds, T value, int headRoom = 0) =>
        PooledJsonWriter.SerializeValue(serializer, formatIds, value, headRoom);

    /// <summary>A rented array whose payload starts <paramref name="headRoom"/> bytes in. Disposing returns it.</summary>
    internal static SerializedPayload FromRented(byte[] rented, int headRoom, int length) => new(rented, rented, headRoom, length);

    /// <summary>An array of its own, from no pool, whose payload starts <paramref name="headRoom"/> bytes in.</summary>
    internal static SerializedPayload FromOwned(byte[] array, int headRoom) => new(Unpooled, array, headRoom, array.Length - headRoom);
}
