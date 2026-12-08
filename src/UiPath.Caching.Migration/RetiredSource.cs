namespace UiPath.Caching.Migration;

/// <summary>The source of a cache registered with none: it answers as a source that is down, so a call that takes the source path finds nothing and writes nothing.</summary>
internal sealed class RetiredSource<T> : ISourceCache<T>
    where T : class
{
    public static RetiredSource<T> Instance { get; } = new();

    public ValueTask<SourceRead<T>> GetAsync(string key, CancellationToken cancellationToken) => new(SourceRead<T>.Unavailable);

    public ValueTask<WriteResult> SetAsync(string key, T value, CacheExpiry expiry, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask<AddResult> TryAddAsync(string key, T value, CacheExpiry expiry, CancellationToken cancellationToken) => new(AddOutcome.NotSent);

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException("A cache registered with no source has no source to clear.");
}
