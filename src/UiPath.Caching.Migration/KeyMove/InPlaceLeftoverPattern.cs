namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The in-place scan pattern of a registered string or hash cache of the move, whose keys the start may leave on the source.</summary>
/// <param name="Cache">The cache.</param>
/// <param name="Pattern">Its in-place scan pattern, which only finds candidates.</param>
/// <param name="Claims">Whether the cache claims a logical key in place, by its key map and ownership predicate; one that throws claims nothing. Null leaves the pattern alone to decide.</param>
/// <param name="MayClaim">The same question for a key that is no in-place leftover: one that throws may belong to the cache, so no unclaimed leftover may be taken from it. Null never holds a key back.</param>
internal sealed record InPlaceLeftoverPattern(string Cache, string Pattern, Func<string, bool>? Claims = null, Func<string, bool>? MayClaim = null);
