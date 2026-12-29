namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The connection of a move that reads INFO for a connection of the application to the same server, with the marks that show whether both are on the same process.</summary>
internal sealed record InfoRoute(IConnectionMultiplexer Application, IConnectionMultiplexer Own, MarkedGenerationSource Marks, RecordSide Side)
{
    /// <summary>The server on the move's own connection; null when that one does not list it.</summary>
    public IServer? OwnServer(IServer server) => EndPointMatch.Find(Own.GetServers(), server.EndPoint);

    /// <summary>Whether <paramref name="server"/> and <paramref name="own"/>, which gave <paramref name="runId"/>, are the same process. Only one node of a cluster has the mark, so there both have to be listed by the address of the node itself, not by an entry address.</summary>
    public Task<bool> IsSameProcessAsync(IServer server, IServer own, string runId, CancellationToken cancellationToken) => server.ServerType == ServerType.Cluster
        ? Task.FromResult(own.EndPoint.Equals(server.EndPoint) && ClusterServers.Lists(Application.GetServers(), server.EndPoint))
        : Marks.IsProcessAsync(Side, server, runId, cancellationToken);
}
