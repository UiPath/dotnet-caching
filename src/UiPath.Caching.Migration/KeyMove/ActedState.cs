namespace UiPath.Caching.Migration.KeyMove;

internal sealed record ActedState(string State, string Direction, long Ep, string Id, int NPop, bool Swept)
{
    /// <summary>The leader published acknowledgement of this identity after the nodes drained the previous epoch.</summary>
    public bool AllAcknowledged { get; init; }

    /// <summary>The reads of the state the node had made when it evaluated the rules this identity came from; 0 when not stamped.</summary>
    public long Reads { get; init; }

    /// <summary>The move of this identity, new each time the group starts to move or turns back; null where only a control record was read.</summary>
    public long? MoveId { get; init; }

    public static ActedState From(StateRecord record) => new(record.State, record.Direction, record.Ep, record.Id, record.NPop, record.Swept == record.Id)
    {
        AllAcknowledged = record.AllAck == record.Id,
        MoveId = record.MoveId,
    };
}
