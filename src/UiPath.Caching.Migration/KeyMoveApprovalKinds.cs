using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The exception tools an operator can approve for a key move group.</summary>
public static class KeyMoveApprovalKinds
{
    /// <summary>Steps back although a node does not meet the gates of the step back.</summary>
    public const string ForceReverse = ApprovalKinds.ForceReverse;

    /// <summary>Abandons a done move and starts every cache of the group cold; only for caches that accept a refill, and never for an instance move group.</summary>
    public const string Abandon = ApprovalKinds.Abandon;

    /// <summary>Deletes the sets left on the side a step leaves behind, which a membership-only set cache never empties; the approval covers the sets and member counts of that moment.</summary>
    public const string DrainDiscard = ApprovalKinds.DrainDiscard;

    /// <summary>Skips one consumer group of a drained stream, which <see cref="IKeyMoveOperations.ApproveStreamGroupAbandonAsync"/> stores.</summary>
    public const string StreamGroupAbandon = ApprovalKinds.StreamGroupAbandon;

    /// <summary>Deletes a drained stream with the entries it still holds, which <see cref="IKeyMoveOperations.ApproveStreamDiscardAsync"/> stores.</summary>
    public const string StreamDrainDiscard = ApprovalKinds.StreamDrainDiscard;

    /// <summary>The first enable of an instance move group, which <see cref="IKeyMoveOperations.EnableInstanceMoveAsync"/> sends; not an approval to store.</summary>
    public const string EnableInstanceMove = ApprovalKinds.EnableInstanceMove;

    /// <summary>The force init of an instance move group after a total loss, which <see cref="IKeyMoveOperations.ForceInitializeAsync"/> sends; not an approval to store.</summary>
    public const string ForceInitialize = ApprovalKinds.ForceInit;

    /// <summary>The rebuild of a lost state record, which <see cref="IKeyMoveOperations.RebuildStateAsync"/> sends; not an approval to store.</summary>
    public const string RebuildState = ApprovalKinds.RebuildState;

    /// <summary>Goes on without a replica's confirmation, which <see cref="IKeyMoveOperations.AcceptUnconfirmedWritesAsync"/> sends; not an approval to store.</summary>
    public const string UnconfirmedWrites = ApprovalKinds.UnconfirmedWrites;

    /// <summary>The exact confirmation text for <paramref name="kind"/>, or null for an unknown kind.</summary>
    public static string? ConfirmTextOf(string kind) => ApprovalKinds.ConfirmTexts.GetValueOrDefault(kind);
}
