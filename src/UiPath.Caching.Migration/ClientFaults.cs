namespace UiPath.Caching.Migration;

/// <summary>Tells a store fault of a client step, which the router answers, from the caller's own error or cancellation, which it throws.</summary>
internal static class ClientFaults
{
    public static bool Answers(Exception exception, CancellationToken cancellationToken) =>
        exception is not (CacheUnavailableException or NotSupportedException or ArgumentException or OutOfMemoryException) &&
        (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested);
}
