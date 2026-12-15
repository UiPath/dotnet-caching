namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The upkeep of a group's control records: the in-place records of a key move, or the records on both instances of an instance move.</summary>
internal interface IControlUpkeep
{
    /// <summary>Republishes the state under a new identity, with the managed set when <paramref name="newCaches"/> changes it.</summary>
    Task<TransitionResult> RebuildAsync(string group, StateRecord state, string? newCaches, SequenceOptions? sequenceOptions, CancellationToken cancellationToken);

    Task CheckOnceAsync(string group, CancellationToken cancellationToken, LeaderLease? lease = null);
}
