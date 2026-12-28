namespace UiPath.Caching.Migration;

/// <summary>The source of a hash cache registered with none: it answers as a source that is down, so a call that takes the source path finds nothing and writes nothing.</summary>
internal sealed class RetiredHashSource<T> : ISourceHashCache<T>
    where T : class
{
    public static RetiredHashSource<T> Instance { get; } = new();

    public ValueTask<SourceRead<IDictionary<string, T?>>> GetAsync(string key, string[]? fields, CancellationToken cancellationToken) => new(SourceRead<IDictionary<string, T?>>.Unavailable);

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashCacheSetOption mode, CacheExpiry expiry, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask<AddResult> TryAddAsync(string key, IDictionary<string, T?> fields, CacheExpiry expiry, CancellationToken cancellationToken) => new(AddOutcome.NotSent);

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask<WriteResult> SetFieldsIfFieldEqualsAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, CacheExpiry expiry, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask<WriteResult> RemoveIfFieldEqualsAsync(string key, string guardField, T? guardValue, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken) => new(WriteOutcome.NotSent);

    public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException("A cache registered with no source has no source to clear.");
}
