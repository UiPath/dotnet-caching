namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Verified terminal evidence: the epoch of the committed record, and done with the sweep done when <paramref name="Swept"/>, else off.</summary>
internal readonly record struct ClaimTerminal(long Epoch, bool Swept, string? PublishedRelease = null);
