namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A destructive data operation that stopped because its identity, lease or evidence is gone, or because a key is not safe to delete.</summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S3871:Exception types should be \"public\"", Justification = "Internal signal caught inside the library (purge outcome and stage driver loop); it never reaches the public API.")]
internal sealed class PurgeRefusedException(PurgeRefusal reason, string message) : Exception(message)
{
    public PurgeRefusal Reason => reason;

    /// <summary>Whether a key is not safe to delete, as opposed to a purge that could not do its work now.</summary>
    public bool Unsafe => reason is PurgeRefusal.UnsafeKey or PurgeRefusal.OverCount;

    /// <summary>The reason as a gate shows it. It names no key.</summary>
    public string Code => reason switch
    {
        PurgeRefusal.UnsafeKey => "unsafe_key",
        PurgeRefusal.OverCount => "over_count",
        PurgeRefusal.StateMoved => "state_moved",
        PurgeRefusal.LeaseLost => "lease_lost",
        PurgeRefusal.GroupStarted => "group_started",
        PurgeRefusal.ControlMismatch => "control_mismatch",
        PurgeRefusal.CountNotStored => "count_not_stored",
        PurgeRefusal.CountNotConfirmed => "count_not_confirmed",
        _ => "keys_remain",
    };
}
