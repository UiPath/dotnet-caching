namespace UiPath.Caching.KeyMove;

/// <summary>The drained side of a group's set caches, for C9, the receiving-side checks and the approved discard.</summary>
internal interface ISetDrain
{
    bool Holds(string group);

    Task<SetResidue> ResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken);

    Task<(int Deleted, bool Void)> DiscardAsync(string group, StateRecord state, string side, SetResidue approved);
}
