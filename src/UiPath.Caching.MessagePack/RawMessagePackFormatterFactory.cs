namespace UiPath.Caching.MessagePack;

// Hands already serialized MessagePack to the serializer's compression, so a large value is not serialized twice.
internal sealed partial class RawMessagePackFormatterFactory : MessagePackFormatterFactory
{
    public override object? CreateFormatter<TWriteBuffer, TReadBuffer>(Type type) =>
        type == typeof(RawMessagePack) ? new RawMessagePackFormatter<TWriteBuffer, TReadBuffer>() : null;
}
