namespace UiPath.Caching.Migration.KeyMove;

internal static class ApprovalKinds
{
    public const string ForceReverse = "force_reverse";
    public const string Abandon = "abandon";
    public const string ForceInit = "force_init";
    public const string EnableInstanceMove = "enable_instance_move";
    public const string RebuildState = "rebuild_state";
    public const string DrainDiscard = "drain_discard";
    public const string StreamGroupAbandon = "stream_group_abandon";
    public const string StreamDrainDiscard = "stream_drain_discard";
    public const string UnconfirmedWrites = "unconfirmed_writes";
    public const string UnconfirmedWritesConfirmation = "go on without a replica and accept that a failover can lose the last writes";
    public const string StreamGroupAbandonConfirmation = "skip a consumer group of the drained stream that has no live consumer";
    public const string StreamDrainDiscardConfirmation = "delete the drained stream with the entries it still holds";
    public const string ForceInitConfirmation = "start the group off and accept possible data loss";
    public const string EnableInstanceMoveConfirmation = "create the enrollment of an instance move group that has never moved";
    public const string RebuildStateConfirmation = "rebuild the state from the surviving control records and hold the group";

    public static readonly IReadOnlyDictionary<string, string> ConfirmTexts = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [ForceReverse] = "reverse although a node does not meet the reverse gates",
        [Abandon] = "abandon the move and start every cache of the group cold",
        [DrainDiscard] = "delete the members left on the drained side of the group's set caches",
        [StreamGroupAbandon] = StreamGroupAbandonConfirmation,
        [StreamDrainDiscard] = StreamDrainDiscardConfirmation,
        [EnableInstanceMove] = EnableInstanceMoveConfirmation,
        [ForceInit] = ForceInitConfirmation,
        [RebuildState] = RebuildStateConfirmation,
        [UnconfirmedWrites] = UnconfirmedWritesConfirmation,
    };
}
