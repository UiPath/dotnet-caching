namespace UiPath.Caching.Migration;

/// <summary>A cache that takes its invalidations on the destination of its group's instance move.</summary>
internal interface IInstanceReceiver
{
    string Group { get; }

    /// <summary>Whether its subscription on the destination reads now.</summary>
    bool ReceivesOnDestination { get; }
}
