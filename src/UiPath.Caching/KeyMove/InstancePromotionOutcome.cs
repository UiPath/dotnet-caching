namespace UiPath.Caching.KeyMove;

/// <summary>
/// How an instance promotion unit ended. Only <see cref="InstancePromotionOutcome.Moved"/> and <see cref="InstancePromotionOutcome.MarkerCleaned"/> changed both copies;
/// <see cref="InstancePromotionOutcome.SourceRetired"/> deleted the source copy and published nothing.
/// </summary>
internal enum InstancePromotionOutcome
{
    /// <summary>The target holds the value, proven on both primaries, and the source copy was deleted and proven.</summary>
    Moved,

    /// <summary>The source holds no value, or it expired before the snapshot.</summary>
    SourceAbsent,

    /// <summary>The destination holds effects and no value, a delete that outranks the source copy: nothing was published, and the source copy was deleted and proven.</summary>
    SourceRetired,

    /// <summary>The destination holds a value other than the source's, or the same value that expires after the deadline of this publish; nothing was published and the source copy stays.</summary>
    TargetDiffers,

    /// <summary>The source lacks a token the target witnessed: it went back in time and was reported.</summary>
    SourceRolled,

    /// <summary>The target lacks a token the source witnessed of it: it lost a proven effect and was reported. Nothing was published.</summary>
    TargetRolled,

    /// <summary>The source changed after the snapshot, at the check, at the publish or at the delete; a target copy stays. The unit may run again.</summary>
    SourceChanged,

    /// <summary>The target lost the value between the publish and the delete; the source copy stays.</summary>
    TargetGone,

    /// <summary>A writer or another promoter replaced the target fence; nothing was published.</summary>
    FenceMoved,

    /// <summary>The value's deadline passed before the publish; nothing was published.</summary>
    Expired,

    /// <summary>The state record is held for reconciliation; the unit deleted no source copy.</summary>
    Held,

    /// <summary>A control identity refused a step, or the state is not one that promotes.</summary>
    Refused,

    /// <summary>The target runs no scripts and is older than 6.2, so it cannot publish a value with a life; the source copy stays.</summary>
    ExpiryUnsupported,

    /// <summary>A connection change or a slow snapshot ended the unit before its next effect.</summary>
    Abandoned,

    /// <summary>An effect was not proven on both primaries; nothing is acknowledged.</summary>
    Unknown,

    /// <summary>A token set is full or a watched transaction kept aborting.</summary>
    Busy,

    /// <summary>A marker sent the unit to the writer's cleanup, which deleted the source copy and the marker.</summary>
    MarkerCleaned,

    /// <summary>A marker sent the unit to the cleanup, but the marker changed, or the destination holds neither a value nor an effect while the source still holds a copy, so nothing was deleted.</summary>
    MarkerKept,

    /// <summary>The cleanup deleted the source copy, but the marker changed or went before its compare-and-delete, so the marker stays as the writer left it.</summary>
    MarkerReplaced,

    /// <summary>The source hash has more fields than a copy takes; nothing was published and the source copy stays.</summary>
    HashTooLarge,

    /// <summary>A field of the source hash has its own TTL, which a copy does not carry; nothing was published and the source copy stays.</summary>
    HashFieldTtl,
}
