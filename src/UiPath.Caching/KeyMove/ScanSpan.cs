namespace UiPath.Caching.KeyMove;

/// <summary>When a scan began and, once it finished, when it ended, as <see cref="TimeProvider"/> timestamps.</summary>
/// <param name="Changed">For instance scans, when a scan last started after a change of the generation or layout.</param>
internal readonly record struct ScanSpan(long Began, long? Ended, long? Changed = null);
