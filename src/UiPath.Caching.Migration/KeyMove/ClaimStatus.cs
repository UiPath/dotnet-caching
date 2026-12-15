namespace UiPath.Caching.Migration.KeyMove;

internal enum ClaimStatus
{
    /// <summary>No field of this token: released, replaced or never made.</summary>
    Absent,

    Pending,

    Open,

    /// <summary>One instance shows OPEN and its peer shows a different phase.</summary>
    Mixed,

    /// <summary>The claim could not be read or was outside the claim grammar.</summary>
    Unknown,
}
