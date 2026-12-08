namespace UiPath.Caching.KeyMove;

/// <summary>What a leader step that retires the drained side of a stream found.</summary>
internal enum StreamRetireOutcome
{
    Retired,
    NotDrained,
    DiscardVoid,
    StateMoved,
    SideMismatch,
    NotDurable,
    NotReady,
}
