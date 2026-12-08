namespace UiPath.Caching.Migration;

/// <summary>One origin load taken from an <see cref="IOriginCap"/>, given back on dispose.</summary>
internal readonly struct OriginHold(IOriginCap? cap) : IDisposable
{
    public void Dispose() => cap?.ExitOrigin();
}
