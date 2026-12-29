namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The server-side identity of the connection a command ran on: the client id, the server's run id and its replication id.</summary>
internal readonly record struct ConnectionProof(long ClientId, string RunId, string ReplicationId)
{
    internal ServerGeneration Generation => new(RunId, ReplicationId);

    /// <summary>Returns the INFO value for a field prefix such as <c>run_id:</c>.</summary>
    internal static string? InfoField(string? info, string name) =>
        info?.Split('\n').FirstOrDefault(l => l.StartsWith(name, StringComparison.Ordinal))?[name.Length..].Trim();

    internal bool SameGeneration(ConnectionProof? other) => other is { } proof && RunId == proof.RunId && ReplicationId == proof.ReplicationId;
}
