using System.Net;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>One primary of a <see cref="FakeSide"/>: its replicas and what its server answers or throws.</summary>
internal sealed record FakePrimary(
    EndPoint EndPoint,
    bool Connected = true,
    int Replicas = 0,
    Exception? Role = null,
    object? Wait = null,
    Exception? Config = null,
    Exception? Info = null,
    Exception? Scan = null,
    bool ScanEndless = false,
    Action? OnScan = null,
    Exception? Client = null,
    Exception? TypedScan = null,
    bool Replica = false,
    Exception? Type = null,
    string AofConfig = "no",
    string? AofInfo = null,
    Exception? PersistenceFault = null)
{
    public string LuaTransactionMode { get; init; } = string.Empty;
}
