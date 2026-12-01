namespace UiPath.Caching.Migration;

/// <summary>Deletes, on the library connection, the keys a glob matches that a predicate says the cache owns.</summary>
internal interface IVersionSweep
{
    /// <returns>How many keys were deleted.</returns>
    Task<long> SweepAsync(string pattern, Func<string, bool> owned, CancellationToken cancellationToken);
}
