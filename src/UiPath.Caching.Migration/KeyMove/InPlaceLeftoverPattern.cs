namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The in-place scan pattern of a registered string or hash cache of the move, whose keys the start may leave on the source.</summary>
internal sealed record InPlaceLeftoverPattern(string Cache, string Pattern);
