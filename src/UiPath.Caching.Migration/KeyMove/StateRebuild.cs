namespace UiPath.Caching.Migration.KeyMove;

/// <summary>An operator's rebuild of a lost state: the identity it gives the new state, who asked for it and why.</summary>
/// <param name="KnownEpoch">The highest epoch a node of the group acts on; 0 when none is known.</param>
internal sealed record StateRebuild(string Id, string OperatorId, string Reason, long KnownEpoch)
{
    /// <summary>Set just before the state is sent, so a failure after it is not taken for one that wrote nothing.</summary>
    public bool Sent { get; set; }
}
