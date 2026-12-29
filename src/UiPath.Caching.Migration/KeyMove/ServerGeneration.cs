namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct ServerGeneration(string RunId, string ReplicationId)
{
    public bool Includes(string runId, string replicationId)
    {
        var runs = RunId.Split(',');
        var replications = ReplicationId.Split(',');
        return runs.Length == replications.Length && Enumerable.Range(0, runs.Length).Any(i => runs[i] == runId && replications[i] == replicationId);
    }

    /// <summary>The generation of the text <c>run:replication</c> that an exit fence stores; null when it is no such text.</summary>
    internal static ServerGeneration? TryParse(string text) => text.Split(':', 2) is [var run, var replication] ? new ServerGeneration(run, replication) : null;

    internal string ControlProof() => "|" + string.Join('|', RunId.Split(',').Zip(ReplicationId.Split(','), static (run, replication) => run + ":" + replication)) + "|";
}
