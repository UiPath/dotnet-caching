namespace UiPath.Caching.MessagePack;

public sealed class MessagePackValueSerializerOptions
{
    /// <summary>A value whose MessagePack bytes reach this size is LZ4-compressed when that makes it smaller; zero compresses every value, <see cref="int.MaxValue"/> none.</summary>
    public int CompressionThresholdBytes { get; set; } = 1024;

    /// <summary>A compressed value that claims more than this many bytes uncompressed is rejected on read; the default is 64 MiB. A claim above 255 times the compressed size is rejected whatever this is. Deserializing can allocate several times the decompressed size (up to about 8x for typed collections, more for an <c>object[]</c> of nils), so size this to available memory.</summary>
    public int MaxDecompressedBytes { get; set; } = 64 * 1024 * 1024;

    /// <summary>Defaults to MessagePack's own defaults for untrusted data plus the contractless formatters, so a value that is not marked for MessagePack still serializes. A null in a member declared non-nullable, and a stored value without a required member, then throw; supply a resolver with <see cref="MessagePackFormatterResolver.ValidateNullableAnnotations"/> or <see cref="MessagePackFormatterResolver.ValidateRequiredMembers"/> off to accept them. Any compression or framing set on it is ignored: the serializer compresses by <see cref="CompressionThresholdBytes"/>.</summary>
    public MessagePackSerializerOptions? SerializerOptions { get; set; }
}
