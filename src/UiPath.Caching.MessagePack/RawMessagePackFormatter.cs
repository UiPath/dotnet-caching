namespace UiPath.Caching.MessagePack;

internal sealed partial class RawMessagePackFormatter<TWriteBuffer, TReadBuffer> : IMessagePackFormatter<TWriteBuffer, TReadBuffer, RawMessagePack>
{
    public void Initialize(MessagePackFormatterResolver resolver)
    {
        // It serves no nested value, so it needs no other formatter.
    }

    public void Serialize(ref TWriteBuffer buffer, ref SerializeState state, RawMessagePack value) => buffer.WriteRaw(value.Bytes.Span);

    public void Deserialize(ref TReadBuffer buffer, ref DeserializeState state, ref RawMessagePack value) => throw new NotSupportedException();
}
