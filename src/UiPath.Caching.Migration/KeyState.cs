namespace UiPath.Caching.Migration;

internal sealed class KeyState : IDisposable
{
    // High bits advance on invalidation. Low bits advance on a successful local value write.
    private const int InvalidationBits = 32;
    private const long InvalidationStep = 1L << InvalidationBits;
    private long _generation;
    private HeardCounts _heard = new(default);

    public SemaphoreSlim Lock { get; } = new(1, 1);

    public int Users { get; set; }

    public long Generation => Volatile.Read(ref _generation);

    /// <summary>What peers did to the key, and what this node did, while the state was held.</summary>
    public HeardMark Heard => _heard.Mark;

    public static bool OnlyLocalWritesBetween(long before, long after) => before >> InvalidationBits == after >> InvalidationBits;

    public void Advance() => Interlocked.Add(ref _generation, InvalidationStep);

    public void AdvanceForLocalWrite() => Interlocked.Increment(ref _generation);

    public void Hear(PeerChangeKinds change) => _heard.Add(change);

    public void Dispose() => Lock.Dispose();
}
