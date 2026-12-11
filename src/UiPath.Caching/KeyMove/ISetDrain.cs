namespace UiPath.Caching.KeyMove;

/// <summary>The drained side of a group's set caches, for C9, the receiving-side checks and the approved discard.</summary>
internal interface ISetDrain
{
    bool Holds(string group);

    Task<SetResidue> ResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken);

    /// <summary>The last fresh count of the side, never waiting for one in flight; null while none has finished.</summary>
    /// <param name="hold">Keeps the last count usable past its reuse window and starts none, while the start round carries it on.</param>
    Task<SetResidue?> LatestResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken, bool hold = false);

    /// <summary>The span of the count of the side running for <paramref name="stateId"/>, else of the last one taken for it.</summary>
    ScanSpan? Span(string group, string stateId, string side);

    /// <summary>The counts in flight for the group, finished or not, for tests.</summary>
    Task Flights(string group);

    /// <summary>Whether a count of the group runs or finished unread, for tests.</summary>
    bool Unread(string group);

    Task<(int Deleted, bool Void)> DiscardAsync(string group, StateRecord state, string side, SetResidue approved);
}
