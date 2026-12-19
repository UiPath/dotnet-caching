namespace UiPath.Caching.Migration;

/// <summary>What the router's stack says about the stream maintainer it runs on a named destination, from its options alone: whether it is registered, and the scan pattern written for it.</summary>
/// <param name="Registered">Whether the stack registers the maintainer.</param>
/// <param name="SearchPattern">The scan pattern written in the stack's options; null for none.</param>
/// <param name="Owns">Whether a scanned stream key is one the maintainer may touch; null for none.</param>
/// <param name="Validate">The checks the maintainer makes of its scan pattern and key strategy when it is built, for the router to run before it holds any stream; null when no maintainer is registered.</param>
internal sealed record StackMaintainerFacts(bool Registered, string? SearchPattern, Func<string, bool>? Owns = null, Func<CancellationToken, Task>? Validate = null);
