namespace UiPath.Caching.Tests.Broadcast;

/// <summary>Draws the given numbers in turn, and the last one from then on.</summary>
internal sealed class Drawn(params double[] values) : Random
{
    private int _next;

    public override double NextDouble() => values[Math.Min(_next++, values.Length - 1)];
}
