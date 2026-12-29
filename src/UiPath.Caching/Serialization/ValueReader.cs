using System.Buffers;
using System.Runtime.InteropServices;

namespace UiPath.Caching.Serialization;

/// <summary>Reads a stored value by its format header: headerless bytes go to the JSON proxy, headered ones to the registered serializer of that id.</summary>
internal sealed class ValueReader(ISerializerProxy<byte[]> json, ValueSerializerRegistry registry)
{
    public const string UnreadableMetric = "uipath.caching.serializer.unreadable";

    // The default proxy writes JSON, and a marked proxy promises the same first bytes; a subclass or another proxy may store bytes that start with a header byte.

    // Only the exact default proxy reads a span: a subclass may override Deserialize.
    private readonly SystemJsonByteSerializerProxy? _defaultProxy = SystemJsonByteSerializerProxy.ExactOrNull(json);

    private readonly IMemorySerializerProxy? _memorySerializer = json as IMemorySerializerProxy;

    // Only a policy that writes a non-JSON format puts headers where a custom proxy could not tell them from its own bytes; Read lists never open the gate.
    /// <summary>False for an unmarked custom proxy or a subclass: its bytes may start with a header byte, so a write it makes cannot stand in for one with a header.</summary>
    public bool ProxyIsHeaderFree { get; } = IsHeaderFree(json);

    /// <summary>The default JSON proxy, or one marked <see cref="IHeaderFreeSerializerProxy"/>; a subclass of the default is not, unless marked.</summary>
    public static bool IsHeaderFree(ISerializerProxy<byte[]> proxy) =>
        SystemJsonByteSerializerProxy.ExactOrNull(proxy) is not null || proxy is IHeaderFreeSerializerProxy;

    /// <summary>Gives <paramref name="proxy"/> the array behind <paramref name="value"/> when it spans all of it, as a whole reply does, and null for the memory of a null array. Any other memory is lent to <paramref name="memory"/>, the same proxy when it takes memory, or else copied.</summary>
    public static T? Deserialize<T>(ISerializerProxy<byte[]> proxy, IMemorySerializerProxy? memory, ReadOnlyMemory<byte> value)
    {
        if (value.Equals(default))
        {
            return proxy.Deserialize<T>(null);
        }

        if (MemoryMarshal.TryGetArray(value, out var segment) && segment.Offset == 0 && segment.Count == segment.Array!.Length)
        {
            return proxy.Deserialize<T>(segment.Array);
        }

        return memory is not null ? memory.DeserializeFromMemory<T>(value) : proxy.Deserialize<T>(value.ToArray());
    }

    /// <summary>The name a format is counted under: <c>json</c>, or what its serializer is registered as.</summary>
    public string NameOf(int formatId) => registry.NameOf(formatId);

    public bool SniffsFor(CachePolicy? policy) =>
        !registry.IsEmpty && (ProxyIsHeaderFree || WritesHeaders(policy));

    public ReadOutcome<T> Read<T>(byte[] value, ReadableFormats? readable = null) => Read<T>(value.AsMemory(), readable);

    /// <summary>As <see cref="Read{T}(byte[], ReadableFormats?)"/>, without copying a slice, such as a frame's inner bytes, unless a proxy other than the default must have an array.</summary>
    public ReadOutcome<T> Read<T>(ReadOnlyMemory<byte> value, ReadableFormats? readable = null)
    {
        if (!ValueHeader.TryRead(value.Span, out var formatId, out var headerLength))
        {
            if (readable is { Json: false })
            {
                return ReadOutcome<T>.Excluded(ReadableFormats.JsonId);
            }

            try
            {
                return ReadOutcome<T>.Read(_defaultProxy is { } proxy ? proxy.DeserializeSpan<T>(value.Span) : Deserialize<T>(json, _memorySerializer, value));
            }
            catch (OutOfMemoryException ex)
            {
                // Headerless bytes read as they do with no registry, where OutOfMemoryException is a logged miss.
                return ReadOutcome<T>.Failed(ex);
            }
        }

        if (formatId < 0 || !registry.TryGetByFormat(formatId, out var serializer))
        {
            return ReadOutcome<T>.Unreadable(formatId);
        }

        if (readable?.Accepts(formatId) == false)
        {
            return ReadOutcome<T>.Excluded(formatId);
        }

        try
        {
            return ReadOutcome<T>.Read(serializer.Deserialize<T>(formatId, new ReadOnlySequence<byte>(value[headerLength..])), formatId);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A miss that keeps the key: a version of T another node writes, or a disposed serializer at shutdown, says nothing about the data.
            return ReadOutcome<T>.Failed(ex);
        }
    }

    private static bool WritesHeaders(CachePolicy? policy) =>
        policy is not null
        && (policy.WriteSerializer is not null
            || (policy.Serializer?.Write is { } name && !string.Equals(name, CacheValueFormats.JsonName, StringComparison.OrdinalIgnoreCase)));
}
