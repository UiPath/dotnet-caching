namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The two key formats of a move.</summary>
internal enum MoveSide
{
    /// <summary>N: the standard keys of the library.</summary>
    Standard,

    /// <summary>L: the in-place keys of the app.</summary>
    InPlace,
}
