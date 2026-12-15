namespace UiPath.Caching.Migration;

/// <summary>A Clear or a key move operation could not be carried out. A cache read or write never throws it: it answers a miss, the factory's value or false.</summary>
public sealed class CacheUnavailableException : Exception
{
    public CacheUnavailableException()
    {
    }

    public CacheUnavailableException(string message)
        : base(message)
    {
    }

    public CacheUnavailableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
