namespace UiPath.Caching.Migration.KeyMove;

internal enum UpkeepVerdict
{
    Healthy,

    /// <summary>A record or a gate is missing, or a record is below the state's <c>ep</c>: repair with <c>Rebuild</c>.</summary>
    Rebuild,

    /// <summary>A record above the state's <c>ep</c>, or at it under another id: the state rolled back or conflicts, never a Rebuild.</summary>
    IdentityConflict,

    /// <summary>off, done after the sweep, or an uncommitted state: no upkeep.</summary>
    NotApplicable,
}
