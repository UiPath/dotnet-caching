namespace UiPath.Caching.FeatureFlags;

/// <summary>A setting read in the background; the router starts it and waits for its first read.</summary>
internal interface IPolledSource : IAsyncDisposable
{
    /// <summary>Completes once the first read has ended, whether it succeeded or not, or the loop has ended.</summary>
    Task FirstRefresh { get; }

    void Start(CancellationToken cancellationToken);
}
