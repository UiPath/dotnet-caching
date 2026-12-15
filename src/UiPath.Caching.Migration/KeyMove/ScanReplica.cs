namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A replica of a scan unit's primary.</summary>
internal sealed record ScanReplica(string Name, IServer? Server);
