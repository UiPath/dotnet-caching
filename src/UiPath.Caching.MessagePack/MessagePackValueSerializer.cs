using System.Buffers;

namespace UiPath.Caching.MessagePack;

internal sealed class MessagePackValueSerializer : ICacheValueSerializer
{
    // MessagePack's reserved extension type for an LZ4 block array: the extension holds each block's uncompressed length.
    private const sbyte Lz4BlockArrayTypeCode = 98;

    // LZ4 cannot expand a block by more than this factor, so a larger claim is corrupt input, not data.
    private const long MaxExpansion = 255;

    private static readonly MessagePackSerializerOptions Default = new(MessagePackFormatterFactory.Default.WithContractless());

    private static readonly MessagePackSerializerOptions CompressRaw =
        new MessagePackSerializerOptions(new RawMessagePackFormatterFactory()).WithLz4BlockArray();

    private readonly MessagePackSerializerOptions _compressing;
    private readonly int _threshold;
    private readonly int _maxDecompressedBytes;

    public MessagePackValueSerializer(MessagePackValueSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegative(options.CompressionThresholdBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDecompressedBytes);

        Options = (options.SerializerOptions ?? Default) with { MessageProcessor = null };
        _threshold = Math.Max(options.CompressionThresholdBytes, 1);
        _maxDecompressedBytes = options.MaxDecompressedBytes;
        _compressing = Options.WithLz4BlockArray(options.MaxDecompressedBytes);
    }

    public IReadOnlyList<int> FormatIds { get; } = MessagePackFormats.ValueIds;

    internal MessagePackSerializerOptions Options { get; }

    public int Serialize<T>(T value, IBufferWriter<byte> target)
    {
        if (_threshold == int.MaxValue)
        {
            MessagePackSerializer.Serialize(target, value, Options);
            return MessagePackFormats.Value;
        }

        using var plain = new PooledBufferWriter();
        MessagePackSerializer.Serialize(plain, value, Options);
        var plainBytes = plain.WrittenMemory;
        // A value above the read limit would be stored compressed and then never read back, so it stays plain.
        if (plainBytes.Length >= _threshold && plainBytes.Length <= _maxDecompressedBytes)
        {
            // MessagePack keeps a compressed result even when it is larger, so the sizes decide which form is stored.
            using var compressed = new PooledBufferWriter();
            MessagePackSerializer.Serialize(compressed, new RawMessagePack(plainBytes), CompressRaw);
            if (compressed.WrittenMemory.Length < plainBytes.Length)
            {
                target.Write(compressed.WrittenMemory.Span);
                return MessagePackFormats.ValueLz4;
            }
        }

        target.Write(plainBytes.Span);
        return MessagePackFormats.Value;
    }

    public T? Deserialize<T>(int formatId, ReadOnlySequence<byte> source)
    {
        switch (formatId)
        {
            case MessagePackFormats.Value:
                return MessagePackSerializer.Deserialize<T>(source, Options);
            case MessagePackFormats.ValueLz4:
                if (!TryReadCompressedHeader(source, out var plainLength))
                {
                    throw new InvalidDataException("A value stored as MessagePack with LZ4 does not hold a compressed block array.");
                }

                if (plainLength > source.Length * MaxExpansion || plainLength > _maxDecompressedBytes)
                {
                    throw new InvalidDataException($"A compressed value of {source.Length} bytes claims {plainLength} bytes uncompressed.");
                }

                return MessagePackSerializer.Deserialize<T>(source, _compressing);
            default:
                throw new InvalidOperationException($"The MessagePack serializer does not own format id 0x{formatId:X2}.");
        }
    }

    private static bool TryReadCompressedHeader(ReadOnlySequence<byte> bytes, out long plainLength)
    {
        plainLength = 0;
        try
        {
            using var reader = new MessagePackReader(bytes);
            if (reader.NextMessagePackType != MessagePackType.Array)
            {
                return false;
            }

            var blocks = reader.ReadArrayHeader() - 1;
            if (blocks < 1 || !reader.TryReadExtHeader(Lz4BlockArrayTypeCode, out var headerLength))
            {
                return false;
            }

            var headerEnd = reader.BytesConsumed + headerLength;
            for (var i = 0; i < blocks; i++)
            {
                var blockLength = reader.ReadInt64();
                if (blockLength < 0)
                {
                    return false;
                }

                plainLength = checked(plainLength + blockLength);
            }

            return reader.BytesConsumed == headerEnd && reader.NextMessagePackType == MessagePackType.Binary;
        }
        catch (Exception e) when (e is MessagePackSerializationException or OverflowException)
        {
            return false;
        }
    }
}
