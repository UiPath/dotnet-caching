namespace UiPath.Caching.Migration;

/// <summary>Registered in the router's stack when the move names a destination connector other than the application's own.</summary>
internal sealed class NamedDestinationMarker(IRedisConnector destination)
{
    /// <summary>The connector the move names as its destination.</summary>
    public IRedisConnector Destination => destination;
}
