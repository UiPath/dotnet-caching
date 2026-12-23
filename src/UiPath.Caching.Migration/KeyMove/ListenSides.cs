namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The instances whose invalidations a node of an instance move group takes.</summary>
[Flags]
internal enum ListenSides
{
    None = 0,
    Src = 1,
    Dst = 2,
    Both = Src | Dst,
}
