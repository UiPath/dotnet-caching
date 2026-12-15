namespace UiPath.Caching.Migration.KeyMove;

internal enum CheckedMoveOutcome
{
    Refused,
    Applied,
    Unknown,
    AlreadyApplied,
    Busy,
}
