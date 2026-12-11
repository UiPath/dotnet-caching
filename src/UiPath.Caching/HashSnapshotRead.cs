namespace UiPath.Caching;

internal readonly record struct HashSnapshotRead<T>(SnapshotOutcome Outcome, ICacheEntry<IDictionary<string, T?>>? Entry);
