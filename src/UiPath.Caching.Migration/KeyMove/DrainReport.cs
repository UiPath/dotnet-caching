namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The confirming pass succeeds only when no keys can move and every skip is accounted for.</summary>
internal sealed record DrainReport(bool Passed, IReadOnlyDictionary<string, long> Residue, long Canary, long ExpectedUnmapped = 0);
