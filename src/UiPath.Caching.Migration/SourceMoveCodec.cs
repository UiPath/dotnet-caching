namespace UiPath.Caching.Migration;

// The source already decoded its atomic snapshot. Only writes need this codec.
internal sealed class SourceMoveCodec<T>(IKeyMoveSource<T> source, bool cacheNulls) : IKeyMoveCodec<T>
    where T : class
{
    public byte[] Encode(T value) => Encode(value, null);

    public byte[] Encode(T value, DateTimeOffset? deadline) =>
        source.EncodeMove(value, deadline, deadline) ?? throw new InvalidOperationException("The move source could not encode the value.");

    public Decoded<T> Decode(byte[] bytes) => throw new NotSupportedException("The move source decodes its own snapshot.");

    public byte[]? EncodeNull() => cacheNulls ? source.EncodeMove(null, null, null) : null;
}
