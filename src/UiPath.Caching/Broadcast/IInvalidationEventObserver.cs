namespace UiPath.Caching.Broadcast;

/// <summary>An observer that takes a topic invalidation as the event itself, so it can read what the event carries. Any other observer is told that events were missed.</summary>
internal interface IInvalidationEventObserver;
