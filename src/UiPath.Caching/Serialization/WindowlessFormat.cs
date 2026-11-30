namespace UiPath.Caching.Serialization;

/// <summary>A format whose frame keeps no stale window, for a value that skips fail-safe; the instant and its anchor stay.</summary>
internal readonly struct WindowlessFormat<TInner>(TInner inner) : IValueFormat
    where TInner : struct, IValueFormat
{
    public ICacheValueSerializer? Writer => inner.Writer;

    public bool Sniff => inner.Sniff;

    public ReadableFormats? Readable => inner.Readable;

    public FrameSpec Frame => inner.Frame with { Window = TimeSpan.Zero };

    public bool Handles(Exception exception) => inner.Handles(exception);
}
