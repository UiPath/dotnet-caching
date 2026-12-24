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

    Task<EndPoint?> ControlOwnerAsync(RedisKey key);

    Task<EndPoint?> StateOwnerAsync(RedisKey key);

    /// <summary>The slot of the key as <see cref="StateDatabase"/> sends it, under the connector's prefix.</summary>
    int StateSlotOf(RedisKey key);
}
