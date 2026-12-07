namespace UiPath.Caching.Redis;

/// <summary>The resilience pipeline gave up a read or removal of a key's expired copy, as an open breaker does, so nothing is known about the key.</summary>
internal sealed class StaleCopyUnansweredException(string message) : InvalidOperationException(message);
