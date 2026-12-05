using StackExchange.Redis;

namespace UiPath.Caching.Redis;

internal static class ConnectionFailedEvent
{
    internal const string Failed = "Redis.ConnectionFailed";
    internal const string MaintenanceHandoff = "Redis.MaintenanceHandoff";
    internal const string Reauthentication = "Redis.Reauthentication";

    // A deliberate drop is no outage, so it must not raise the failure alert.
    internal static string NameFor(ConnectionFailureType failureType) => failureType switch
    {
        ConnectionFailureType.MaintenanceHandoff => MaintenanceHandoff,
        ConnectionFailureType.Reauthentication => Reauthentication,
        _ => Failed,
    };
}
