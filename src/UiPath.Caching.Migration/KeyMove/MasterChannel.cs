using System.Net;
using StackExchange.Redis.KeyspaceIsolation;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed class MasterChannel : IMasterChannel
{
    private readonly IConnectionMultiplexer _mux;

    public MasterChannel(IConnectionMultiplexer mux, EndPoint endpoint, string connectorPrefix, bool useScripts, Version? serverVersion)
    {
        _mux = mux;
        Endpoint = endpoint;
        var database = mux.GetDatabase();
        ControlDatabase = connectorPrefix.Length == 0 ? database : database.WithKeyPrefix(connectorPrefix);
        Control = new MoveScripts(ControlDatabase, useScripts, serverVersion);
        StateDatabase = ControlDatabase;
        ProbeDatabase = database;
        State = Control;
    }

    public EndPoint Endpoint { get; }

    public MoveScripts Control { get; }

    public IDatabase ControlDatabase { get; }

    public MoveScripts State { get; }

    public IDatabase StateDatabase { get; }

    public IDatabase ProbeDatabase { get; }

    public Task<EndPoint?> ControlOwnerAsync(RedisKey key) => ControlDatabase.IdentifyEndpointAsync(key, CommandFlags.DemandMaster);

    public Task<EndPoint?> StateOwnerAsync(RedisKey key) => StateDatabase.IdentifyEndpointAsync(key, CommandFlags.DemandMaster);

    public Task<EndPoint?> ProbeOwnerAsync(RedisKey key) => ProbeDatabase.IdentifyEndpointAsync(key, CommandFlags.DemandMaster);

    public async ValueTask DisposeAsync() => await _mux.DisposeAsync().ConfigureAwait(false);
}
