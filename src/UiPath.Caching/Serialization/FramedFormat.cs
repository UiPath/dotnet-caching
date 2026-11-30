namespace UiPath.Caching.Serialization;

/// <summary>A format that also writes an entry frame; every other member is the inner format's.</summary>
internal readonly struct FramedFormat<TInner>(TInner inner, FrameSpec frame) : IValueFormat
    where TInner : struct, IValueFormat
{
    public ICacheValueSerializer? Writer => inner.Writer;

    public bool Sniff => inner.Sniff;

    public ReadableFormats? Readable => inner.Readable;

    public FrameSpec Frame => frame;

    public bool Handles(Exception exception) => inner.Handles(exception);
}
