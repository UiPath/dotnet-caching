namespace UiPath.Caching;

/// <summary>What a peer's event says about a value that was generated before it.</summary>
[Flags]
internal enum PeerChangeKinds
{
    None = 0,
    Removal = 1,
    Write = 2,
    Undo = 4,
}
