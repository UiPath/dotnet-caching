namespace UiPath.Caching.Migration.KeyMove;

internal sealed record ActedState(string State, string Direction, long Ep, string Id, int NPop, bool Swept)
{
    /// <summary>The leader published acknowledgement of this identity after the nodes drained the previous epoch.</summary>
    public bool AllAcknowledged { get; init; }

    /// <summary>The reads of the state the node had made when it evaluated the rules this identity came from; 0 when not stamped.</summary>
    public long Reads { get; init; }

    /// <summary>The forward run of the move, the same from its start until copying-back begins or a recovery rebuilds the state; null where the state holds none or only a control record was read.</summary>
    public string? Run { get; init; }

    public static ActedState From(StateRecord record) => new(record.State, record.Direction, record.Ep, record.Id, record.NPop, record.Swept == record.Id)
    {
        AllAcknowledged = record.AllAck == record.Id,
        Run = RunOf(record),
    };

    /// <summary>Whether <paramref name="record"/> is older than this identity, or another one of its epoch, as in a Redis restored to an older copy: it says nothing about the move.</summary>
    public bool Refuses(StateRecord record) => record.Ep < Ep || (record.Ep == Ep && record.Id != Id);

    private static string? RunOf(StateRecord record)
    {
        var run = record.Direction == "rev" ? record.RetiringGeneration : record.ForwardGeneration;
        if (run.Length == 0)
        {
            return null;
        }

        return record.Field(StateFields.RecoveredAs) is { Length: > 0 } recovery ? $"{run}/{recovery}" : run;
    }
}
