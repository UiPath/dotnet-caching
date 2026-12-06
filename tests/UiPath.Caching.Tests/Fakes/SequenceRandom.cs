namespace UiPath.Caching.Tests.Fakes;

/// <summary>A random source that answers each draw with the next fraction of its bound, repeating the last one; counts the draws.</summary>
internal sealed class SequenceRandom(params double[] fractions) : Random
{
    private int _draws;

    public int Draws => Volatile.Read(ref _draws);

    public override long NextInt64(long maxValue)
    {
        var draw = Interlocked.Increment(ref _draws) - 1;
        return (long)(maxValue * fractions[Math.Min(draw, fractions.Length - 1)]);
    }
}
