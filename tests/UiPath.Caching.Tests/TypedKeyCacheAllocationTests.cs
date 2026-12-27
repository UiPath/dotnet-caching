using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class TypedKeyCacheAllocationTests : IDisposable
{
    private const string Provider = KnownCacheProviderNames.InMemory;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly Func<Member, CacheKey> Format = static key => $"{key.Tenant}:{key.User}";
    private static readonly Func<Member, CancellationToken, Task<bool>> Generator = static (_, _) => Task.FromResult(false);

    private readonly ServiceProvider _services = new ServiceCollection()
        .AddSingleton<TimeProvider>(new ManualTimeProvider())
        .AddLogging()
        .AddCaching(b => b.AddMemory())
        .BuildServiceProvider();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ICacheFactory Factory => _services.GetRequiredService<ICacheFactory>();

    [Fact]
    public async Task A_typed_hit_allocates_no_more_than_the_inner_hit()
    {
        var keys = new PrefixCacheKeyStrategy("items");
        var typed = Factory.CreateCacheFrom(CacheDefinition.Create<string, Item>("items", Provider, keys));
        var inner = Factory.CreateCache<Item>(Provider, keys);
        await inner.SetAsync("a", new Item(1), Hour, Ct);
        (await typed.TryGetAsync("a", Ct)).Should().Be(new CacheValue<Item>(true, new Item(1)));

        var innerBytes = await LeastBytes(() => inner.GetAsync("a", Ct));
        var typedBytes = await LeastBytes(() => typed.TryGetAsync("a", Ct));

        typedBytes.Should().BeLessThanOrEqualTo(innerBytes);
    }

    [Fact]
    public async Task A_typed_hit_of_a_struct_key_and_value_allocates_no_more_than_the_inner_hit()
    {
        var (typed, inner) = Flags();
        var key = new Member(1, 2);
        await typed.SetAsync(key, true, Hour, Ct);
        (await typed.TryGetAsync(key, Ct)).Should().Be(new CacheValue<bool>(true, true));

        var innerBytes = await LeastBytes(() => inner.GetAsync(Format(key), Ct));
        var typedBytes = await LeastBytes(() => typed.TryGetAsync(key, Ct));

        typedBytes.Should().BeLessThanOrEqualTo(innerBytes);
    }

    [Fact]
    public async Task A_typed_get_or_add_hit_allocates_no_more_than_the_inner_hit()
    {
        var (typed, inner) = Flags();
        var key = new Member(1, 2);
        await typed.SetAsync(key, true, Hour, Ct);
        (await typed.GetOrAddAsync(key, Generator, Ct)).Should().BeTrue();

        var innerBytes = await LeastBytes(() => inner.GetOrAddAsync(Format(key), (key, Generator), static (_, _) => Task.FromResult<bool?>(false), Ct));
        var typedBytes = await LeastBytes(() => typed.GetOrAddAsync(key, Generator, Ct));

        typedBytes.Should().BeLessThanOrEqualTo(innerBytes);
    }

    [Fact]
    public async Task A_typed_batch_hit_allocates_only_its_keys_and_its_answer_beyond_the_inner_hit()
    {
        var (typed, inner) = Flags();
        Member[] keys = [new(1, 2), new(1, 3)];
        await typed.SetAsync([new(keys[0], true), new(keys[1], false)], Hour, Ct);
        (await typed.TryGetAsync(keys, Ct)).Should().Equal(new CacheValue<bool>(true, true), new CacheValue<bool>(true, false));

        var innerReadBytes = await LeastBytes(async () =>
        {
            return await ((IPositionalRead<bool?>)inner).GetByPositionAsync<Flag, CacheValue<bool>>([Format(keys[0]), Format(keys[1])], Ct);
        });
        var innerAddBytes = await LeastBytes(async () =>
        {
            await inner.GetOrAddAsync([new(Format(keys[0]), 0), new(Format(keys[1]), 1)], static (int[] _, CancellationToken _) => Task.FromResult<KeyValuePair<int, bool?>[]>([]), Ct);
            return new CacheValue<bool>[keys.Length];
        });

        (await LeastBytes(() => typed.TryGetAsync(keys, Ct))).Should().BeLessThanOrEqualTo(innerReadBytes);
        (await LeastBytes(() => typed.GetOrAddAsync(keys, static (_, _) => Task.FromResult<KeyValuePair<Member, bool>[]>([]), Ct))).Should().BeLessThanOrEqualTo(innerAddBytes);
    }

    public void Dispose() => _services.Dispose();

    private static async Task<long> LeastBytes<T>(Func<ValueTask<T>> call)
    {
        var least = long.MaxValue;
        for (var round = 0; round < 64; round++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            await call();
            least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return least;
    }

    private (ICache<Member, bool> Typed, ICache<bool?> Inner) Flags()
    {
        var keys = new PrefixCacheKeyStrategy("flags");
        return (Factory.CreateCacheFrom(CacheDefinition.Create<Member, bool>("flags", Provider, keys, keyFormat: Format)), Factory.CreateCache<bool?>(Provider, keys));
    }

    private readonly struct Flag : IValueShape<bool?, CacheValue<bool>>
    {
        public static CacheValue<bool> Of(CacheKey key, bool? value) => new(value is not null, value ?? false);
    }

    private readonly record struct Member(int Tenant, int User);

    private sealed record Item(int Value);
}
