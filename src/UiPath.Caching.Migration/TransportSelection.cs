namespace UiPath.Caching.Migration;

/// <summary>Whether the stack publishes over Redis Streams, asked of the topic factory once and kept until a start attempt begins, so classifying many keys, validating the maintainer and creating it resolve the factory once. An answer that threw is not kept.</summary>
internal sealed class TransportSelection(Func<bool> resolve)
{
    private bool? _selected;

    public bool Get() => _selected ??= resolve();

    /// <summary>Forgets the answer: the start attempt that begins asks the topic factory afresh.</summary>
    public void Reset() => _selected = null;
}
