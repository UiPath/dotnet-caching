namespace UiPath.Caching.Migration.KeyMove;

/// <summary>When a scan began and, once it finished, when it ended, as <see cref="TimeProvider"/> timestamps.</summary>
internal readonly record struct ScanSpan(long Began, long? Ended, long? Changed = null);
