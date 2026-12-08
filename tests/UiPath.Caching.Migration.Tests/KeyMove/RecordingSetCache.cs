namespace UiPath.Caching.Migration.Tests.KeyMove;

// The plain path of a set client: it records each call by name and answers as an empty set does.
internal sealed class RecordingSetCache : ISetCache
{
    public List<string> Calls { get; } = [];

    public string Name => "recording";

    public ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(AddAsync), true);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(AddAsync), 1L);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(AddAsync), 1L);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(AddAsync), 1L);

    public ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(PopAsync), default(T));

    public ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(PopAsync), (IReadOnlyCollection<T?>)[]);

    public ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => Answer(nameof(MembersAsync), (IReadOnlyCollection<T?>)[]);

    public ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default) => Answer(nameof(ContainsItemAsync), false);

    public ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default) => Answer(nameof(CountAsync), 0L);

    public ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default) => Answer(nameof(RemoveItemAsync), false);

    public ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default) => Answer(nameof(RemoveItemsAsync), 0L);

    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default) => Answer(nameof(RemoveAsync), false);

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default) => Answer(nameof(ContainsAsync), false);

    public void Dispose()
    {
        // Nothing to release.
    }

    private ValueTask<TResult> Answer<TResult>(string call, TResult result)
    {
        Calls.Add(call);
        return ValueTask.FromResult(result);
    }
}
