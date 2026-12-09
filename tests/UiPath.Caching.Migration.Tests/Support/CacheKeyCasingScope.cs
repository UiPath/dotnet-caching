namespace UiPath.Caching.Migration.Tests.Support;

// Puts back the process wide casing a test found, however many AddCaching builds set it in between.
internal sealed class CacheKeyCasingScope : IDisposable
{
    private readonly CacheKeyCasing _found = CacheKey.DefaultCasing;

    public void Dispose() => CacheKey.DefaultCasing = _found;
}
