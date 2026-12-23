using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A connection of its own to one master: the writes and the <c>WAIT</c> that confirms them travel on it, never on the application's connection, and a <see cref="ServerBarrier"/> over its databases is the only thing that waits.</summary>
internal interface IMasterChannel : IAsyncDisposable
{
    EndPoint Endpoint { get; }

    MoveScripts Control { get; }

    IDatabase ControlDatabase { get; }

    MoveScripts State { get; }

    IDatabase StateDatabase { get; }

    /// <summary>The view with no connector prefix, for the durability probes only: a prefix with a hash tag would send every master's probe to one slot.</summary>
    IDatabase ProbeDatabase { get; }

    Task<EndPoint?> ControlOwnerAsync(RedisKey key);

    Task<EndPoint?> StateOwnerAsync(RedisKey key);

    Task<EndPoint?> ProbeOwnerAsync(RedisKey key);
}
