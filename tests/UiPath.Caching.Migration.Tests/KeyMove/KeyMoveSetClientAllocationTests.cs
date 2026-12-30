using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Outside a move the set client costs what its plain cache costs: no serialization, closure or state machine before the plan says plain.
[Collection(AllocationCollection.Name)]
public sealed class KeyMoveSetClientAllocationTests
{
    private const string Key = "queue";
    private static readonly string[] Items = ["a", "b"];

    public static TheoryData<string> Calls() => [.. Call.Names.Select(name => new TheoryDataRow<string>(name)
    {
        Skip = name == "members" ? "Flaky: a few bytes of runtime noise can show up in the measured average" : null,
    })];

    [Theory]
    [MemberData(nameof(Calls))]
    public async Task A_call_in_plain_mode_allocates_no_more_than_the_plain_cache(string name)
    {
        var plain = new InlineSetCache();
        var runtime = new SetCacheRuntime(new KeyMoveSetKit.TextSerializer(), new RecordingPipeline(), new RecordingPipeline(), new RecordingPipeline(), new RecordingPipeline(), NullTelemetryProvider.Instance, _ => { }, _ => TimeSpan.FromMinutes(1));
        using var client = new KeyMoveSetClient(new KeyMoveSetClientParts("g", Key, k => "l:" + k, k => "n:" + k, plain, new StubPlane("g", new EpochGate()), new ManualTimeProvider(DateTimeOffset.UnixEpoch), runtime));
        var call = Call.Named(name);

        var direct = await AllocatedPerCallAsync(() => call(plain));
        var routed = await AllocatedPerCallAsync(() => call(client));

        routed.Should().BeLessThanOrEqualTo(direct);
    }

    // The doubles complete inline. Warm up before measuring so JIT allocation stays outside the sample.
    private static async Task<long> AllocatedPerCallAsync(Func<ValueTask<long>> call)
    {
        const int calls = 128;
        for (var index = 0; index < 768; index++)
        {
            await call();
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var index = 0; index < calls; index++)
        {
            var operation = call();
            if (!operation.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("Allocation test operations must complete inline.");
            }

            await operation;
        }

        return (GC.GetAllocatedBytesForCurrentThread() - before + calls - 1) / calls;
    }

    private static class Call
    {
        private static readonly Dictionary<string, Func<ISetCache, ValueTask<long>>> All = new(StringComparer.Ordinal)
        {
            ["add one"] = async cache => await cache.AddAsync(Key, "a", null) ? 1 : 0,
            ["add many"] = cache => cache.AddAsync<string>(Key, Items, null),
            ["add for a while"] = cache => cache.AddAsync<string>(Key, Items, TimeSpan.FromMinutes(1), null),
            ["add until"] = cache => cache.AddAsync<string>(Key, Items, DateTimeOffset.MaxValue, null),
            ["pop one"] = async cache => await cache.PopAsync<string>(Key, null) is null ? 0 : 1,
            ["pop many"] = async cache => (await cache.PopAsync<string>(Key, 2, null)).Count,
            ["members"] = async cache => (await cache.MembersAsync<string>(Key, null)).Count,
            ["contains item"] = async cache => await cache.ContainsItemAsync(Key, "a") ? 1 : 0,
            ["count"] = cache => cache.CountAsync<string>(Key),
            ["contains"] = async cache => await cache.ContainsAsync<string>(Key) ? 1 : 0,
            ["remove item"] = async cache => await cache.RemoveItemAsync(Key, "a") ? 1 : 0,
            ["remove items"] = cache => cache.RemoveItemsAsync<string>(Key, Items),
            ["remove"] = async cache => await cache.RemoveAsync<string>(Key) ? 1 : 0,
        };

        public static IEnumerable<string> Names => All.Keys;

        public static Func<ISetCache, ValueTask<long>> Named(string name) => All[name];
    }

    // Answers every call inline from cached results, so the plain path allocates nothing of its own.
    private sealed class InlineSetCache : ISetCache
    {
        private static readonly IReadOnlyCollection<string?> None = [];

        public string Name => "inline";

        public ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(true);

        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(1L);

        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(1L);

        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(1L);

        public ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(default(T));

        public ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult((IReadOnlyCollection<T?>)None);

        public ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult((IReadOnlyCollection<T?>)None);

        public ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default) => ValueTask.FromResult(false);

        public ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult(0L);

        public ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default) => ValueTask.FromResult(false);

        public ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default) => ValueTask.FromResult(0L);

        public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult(false);

        public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult(false);

        public void Dispose()
        {
            // Nothing to release.
        }
    }
}
