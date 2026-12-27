namespace UiPath.Caching.Migration;

/// <summary>How many of each change were heard up to one moment.</summary>
internal readonly record struct HeardMark(long Removals, long Writes, long Undos)
{
    public static HeardMark operator +(HeardMark left, HeardMark right) =>
        new(left.Removals + right.Removals, left.Writes + right.Writes, left.Undos + right.Undos);

    public PeerChange Since(HeardMark earlier) =>
        (Removals != earlier.Removals ? PeerChange.Removal : PeerChange.None)
        | (Writes != earlier.Writes ? PeerChange.Write : PeerChange.None)
        | (Undos != earlier.Undos ? PeerChange.Undo : PeerChange.None);
}
