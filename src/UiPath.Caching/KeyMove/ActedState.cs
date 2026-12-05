namespace UiPath.Caching.KeyMove;

/// <param name="Swept">The L sweep of a done identity completed (<c>lswept</c> equals the id).</param>
internal sealed record ActedState(string State, string Direction, long Ep, string Id, int NPop, bool Swept)
{
    /// <summary>The leader published acknowledgement of this identity after the nodes drained the previous epoch.</summary>
    public bool AllAcknowledged { get; init; }

    public static ActedState From(StateRecord record) => new(record.State, record.Direction, record.Ep, record.Id, record.NPop, record.Swept == record.Id)
    {
        AllAcknowledged = record.AllAck == record.Id,
    };
}
