namespace UiPath.Caching.KeyMove;

internal enum ClaimStatus
{
    /// <summary>No field of this token: released, replaced or never made.</summary>
    Absent,

    Pending,

    Open,

    /// <summary>The claim could not be read or was outside the claim grammar.</summary>
    Unknown,
}
