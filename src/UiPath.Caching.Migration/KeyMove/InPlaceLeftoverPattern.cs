namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The in-place scan pattern of a registered string or hash cache of the move, whose keys the start may leave on the source.</summary>
/// <param name="Cache">The cache.</param>
/// <param name="Pattern">Its in-place scan pattern, which only finds candidates.</param>
/// <param name="Claims">Whether the cache claims a logical key in place, by its key map and ownership predicate. It may throw: the registration asks it once per key and takes a failure to mean the key may be the cache's, which keeps it out of the unclaimed class. Null leaves the pattern alone to decide.</param>
internal sealed record InPlaceLeftoverPattern(string Cache, string Pattern, Func<string, bool>? Claims = null);
