using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

#pragma warning disable xUnit1051 // the cases read as an application calls the cache, with the default token

public sealed class TypedKeyCacheFillTests : IDisposable
{
    private const string Provider = KnownCacheProviderNames.InMemory;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy ShortLifetime = new() { DistributedExpiration = Lifetime, FailSafeEnabled = true };
    private static readonly DateTimeOffset Modified1 = new(2025, 6, 1, 0, 0, 0, TimeSpan.Zero);

    private ServiceProvider? _services;

    private ManualTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private ICacheFactory Factory => (_services ??= new ServiceCollection()
        .AddSingleton<TimeProvider>(Clock)
        .AddLogging()
        .AddCaching(b => b.AddMemory())
        .BuildServiceProvider()).GetRequiredService<ICacheFactory>();

    [Fact]
    public async Task A_fill_keeps_the_value_that_is_already_there()
    {
        var cache = Create<int, int>("counts");
        await cache.SetAsync(1, 5, Hour);

        var result = await cache.TryFillAsync(1, 9, Hour);

        result.Outcome.Should().Be(FillOutcome.Existed);
        result.Existing.Should().Be(5);
        (await cache.TryGetAsync(1)).Value.Should().Be(5);
    }

    [Fact]
    public async Task A_fill_of_a_missing_key_adds_the_value()
    {
        var cache = Create<string, Item>("items");
        var deadline = Clock.GetUtcNow() + Hour;

        (await cache.TryFillAsync("a", new Item(1), deadline)).Should().Be(new FillResult<Item>(FillOutcome.Added, null));
        (await cache.TryFillAsync("a", new Item(2), deadline)).Should().Be(new FillResult<Item>(FillOutcome.Existed, new Item(1)));
        (await cache.ExpireTimeAsync("a")).Should().Be(deadline);
    }

    [Fact]
    public async Task A_fill_of_bytes_answers_with_the_bytes_already_there()
    {
        var cache = Create<string, ReadOnlyMemory<byte>>("blobs");

        (await cache.TryFillAsync("a", new byte[] { 1, 2 }, Hour)).Outcome.Should().Be(FillOutcome.Added);
        (await cache.ExpireTimeAsync("a")).Should().Be(Clock.GetUtcNow() + Hour);
        var again = await cache.TryFillAsync("a", new byte[] { 3 }, Hour);

        again.Outcome.Should().Be(FillOutcome.Existed);
        again.Existing.ToArray().Should().Equal(1, 2);
    }

    [Fact]
    public async Task A_set_if_changed_compares_with_the_callers_comparer()
    {
        var cache = Create<string, Item>("items");
        await cache.SetAsync("a", new Item(1), Lifetime);
        var anyItem = EqualityComparer<Item>.Create((_, _) => true, _ => 0);

        (await cache.SetIfChangedAsync("a", new Item(3), anyItem, Hour)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        (await cache.SetIfChangedAsync("a", new Item(1), EqualityComparer<Item>.Default, Hour)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        (await cache.SetIfChangedAsync("a", new Item(2), EqualityComparer<Item>.Default, Hour)).Outcome.Should().Be(ChangeOutcome.Replaced);
        (await cache.TryGetAsync("a")).Value.Should().Be(new Item(2));
        (await cache.ExpireTimeAsync("a")).Should().Be(Clock.GetUtcNow() + Hour);
    }

    [Fact]
    public async Task A_set_if_changed_of_a_plain_struct_compares_with_the_callers_comparer()
    {
        var cache = Create<string, int>("counts");
        var sameParity = EqualityComparer<int>.Create((x, y) => x % 2 == y % 2, x => x % 2);
        var deadline = Clock.GetUtcNow() + Hour;

        (await cache.SetIfChangedAsync("a", 0, sameParity, deadline)).Outcome.Should().Be(ChangeOutcome.Filled);
        (await cache.SetIfChangedAsync("a", 2, sameParity, deadline)).Should().Be(new ChangeResult<int>(ChangeOutcome.Unchanged, 0));
        (await cache.SetIfChangedAsync("a", 3, sameParity, deadline)).Outcome.Should().Be(ChangeOutcome.Replaced);
        (await cache.TryGetAsync("a")).Value.Should().Be(3);
        (await cache.ExpireTimeAsync("a")).Should().Be(deadline);
    }

    [Fact]
    public async Task A_set_if_changed_of_bytes_compares_with_the_callers_comparer()
    {
        var cache = Create<string, ReadOnlyMemory<byte>>("blobs");
        var bytes = EqualityComparer<ReadOnlyMemory<byte>>.Create((x, y) => x.Span.SequenceEqual(y.Span), x => x.Length);
        await cache.SetAsync("a", new byte[] { 1 }, Hour);

        (await cache.SetIfChangedAsync("a", new byte[] { 1 }, bytes, Hour)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        (await cache.SetIfChangedAsync("a", new byte[] { 2 }, bytes, Clock.GetUtcNow() + Hour)).Outcome.Should().Be(ChangeOutcome.Replaced);
        (await cache.TryGetAsync("a")).Value.ToArray().Should().Equal(2);
    }

    [Fact]
    public async Task An_empty_value_over_an_empty_value_is_unchanged()
    {
        var cache = Create<string, ReadOnlyMemory<byte>>("blobs");
        var bytes = EqualityComparer<ReadOnlyMemory<byte>>.Create((x, y) => x.Span.SequenceEqual(y.Span), x => x.Length);
        await cache.SetAsync("a", ReadOnlyMemory<byte>.Empty, Lifetime);

        (await cache.SetIfChangedAsync("a", ReadOnlyMemory<byte>.Empty, bytes, Hour)).Outcome.Should().Be(ChangeOutcome.Unchanged);
        (await cache.ExpireTimeAsync("a")).Should().Be(Clock.GetUtcNow() + Lifetime);
    }

    [Fact]
    public void A_missing_stored_value_never_equals_a_value()
    {
        var numbers = NullableValue<int>.ToStored(EqualityComparer<int>.Default, null);
        var bytes = BytesValue.ToStored(EqualityComparer<ReadOnlyMemory<byte>>.Create((_, _) => true, _ => 1), null);
        ReadOnlyMemory<byte> some = new byte[] { 1 };

        numbers.Equals(null, 0).Should().BeFalse();
        numbers.Equals(0, null).Should().BeFalse();
        numbers.Equals(0, 0).Should().BeTrue();
        numbers.GetHashCode(7).Should().Be(EqualityComparer<int>.Default.GetHashCode(7));
        bytes.Equals(ReadOnlyMemory<byte>.Empty, some).Should().BeFalse();
        bytes.Equals(some, ReadOnlyMemory<byte>.Empty).Should().BeFalse();
        bytes.Equals(some, some).Should().BeTrue();
        bytes.Equals(ReadOnlyMemory<byte>.Empty, Array.Empty<byte>()).Should().BeTrue();
        bytes.GetHashCode(ReadOnlyMemory<byte>.Empty).Should().Be(bytes.GetHashCode(Array.Empty<byte>()));
        bytes.GetHashCode(some).Should().Be(1);
        var byReference = BytesValue.ToStored(EqualityComparer<ReadOnlyMemory<byte>>.Default, null);
        byReference.GetHashCode(ReadOnlyMemory<byte>.Empty).Should().Be(byReference.GetHashCode(Array.Empty<byte>()));
    }

    [Fact]
    public async Task A_comparer_passed_again_reaches_the_provider_as_the_same_instance()
    {
        await PassComparers<int, int?>(1, EqualityComparer<int>.Create((_, _) => true, _ => 0), EqualityComparer<int>.Create((_, _) => false, _ => 0));
        await PassComparers<ReadOnlyMemory<byte>, ReadOnlyMemory<byte>>(
            new byte[] { 1 },
            EqualityComparer<ReadOnlyMemory<byte>>.Create((_, _) => true, _ => 0),
            EqualityComparer<ReadOnlyMemory<byte>>.Create((_, _) => false, _ => 0));
    }

    [Fact]
    public async Task A_fill_or_change_of_a_plain_struct_that_answers_later_is_mapped()
    {
        var fill = new TaskCompletionSource<FillResult<int?>>();
        var change = new TaskCompletionSource<ChangeResult<int?>>();

        var filled = NullableValue<int>.FromStored(new ValueTask<FillResult<int?>>(fill.Task));
        var changed = NullableValue<int>.FromStored(new ValueTask<ChangeResult<int?>>(change.Task));
        fill.SetResult(new(FillOutcome.Existed, 4, Modified1));
        change.SetResult(new(ChangeOutcome.Unchanged, 6, Modified1));

        (await filled).Should().Be(new FillResult<int>(FillOutcome.Existed, 4, Modified1));
        (await changed).Should().Be(new ChangeResult<int>(ChangeOutcome.Unchanged, 6, Modified1));
    }

    [Fact]
    public async Task A_conditional_refresh_gives_the_generator_the_previous_value()
    {
        var cache = Create<string, Item>("items", ShortLifetime);
        await cache.GetOrAddAsync("a", (_, ctx, _) => Task.FromResult(ctx.Modified(new Item(1), "v1")));
        Clock.Advance(Lifetime * 2);
        Item? previous = null;

        var refreshed = await cache.GetOrAddAsync("a", (_, ctx, _) => { previous = ctx.PreviousValue; return Task.FromResult(ctx.NotModified()); });

        previous.Should().Be(new Item(1));
        refreshed.Should().Be(new Item(1));
    }

    [Fact]
    public async Task A_conditional_refresh_of_a_plain_struct_carries_the_value_the_validators_and_the_expiration()
    {
        var cache = Create<string, int>("counts", ShortLifetime);
        var seen = new List<(string Key, bool Has, int Value, string? ETag, DateTimeOffset? LastModified)>();
        Task<int> Run(Func<GeneratorContext<int>, GeneratorResult<int>> answer) => cache.GetOrAddAsync("a", (key, ctx, _) =>
        {
            seen.Add((key, ctx.HasPreviousValue, ctx.PreviousValue, ctx.ETag, ctx.LastModified));
            return Task.FromResult(answer(ctx));
        }).AsTask();

        (await Run(ctx => ctx.Modified(0, "v1", Modified1))).Should().Be(0);
        Clock.Advance(Lifetime * 2);
        var confirmedUntil = Clock.GetUtcNow().AddSeconds(30);
        (await Run(ctx => ctx.NotModified(confirmedUntil))).Should().Be(0);
        (await cache.ExpireTimeAsync("a")).Should().Be(confirmedUntil);
        Clock.Advance(Lifetime * 2);
        var modifiedUntil = Clock.GetUtcNow().AddSeconds(40);
        (await Run(ctx => ctx.Modified(9, "v2", expiration: modifiedUntil))).Should().Be(9);
        (await cache.ExpireTimeAsync("a")).Should().Be(modifiedUntil);

        seen.Should().Equal(
            ("a", false, 0, null, null),
            ("a", true, 0, "v1", Modified1),
            ("a", true, 0, "v1", Modified1));
    }

    [Fact]
    public async Task A_refreshed_plain_struct_that_skips_fail_safe_is_not_kept()
    {
        var cache = Create<string, int>("counts", ShortLifetime);
        await cache.GetOrAddAsync("a", (_, ctx, _) => Task.FromResult(ctx.Modified(1) with { SkipFailSafe = true }));
        Clock.Advance(Lifetime * 2);
        bool? had = null;

        await cache.GetOrAddAsync("a", (_, ctx, _) => { had = ctx.HasPreviousValue; return Task.FromResult(ctx.Modified(2)); });

        had.Should().BeFalse();
    }

    [Fact]
    public async Task A_confirmation_from_another_context_of_a_plain_struct_is_refused()
    {
        var cache = Create<string, int>("counts", ShortLifetime);
        await cache.GetOrAddAsync("a", (_, ctx, _) => Task.FromResult(ctx.Modified(1, "v1")));
        Clock.Advance(Lifetime * 2);
        GeneratorContext<int> first = default;
        await cache.GetOrAddAsync("a", (_, ctx, _) => { first = ctx; return Task.FromResult(ctx.NotModified()); });
        Clock.Advance(Lifetime * 2);

        var again = async () => await cache.GetOrAddAsync("a", (_, _, _) => Task.FromResult(first.NotModified()));

        await again.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void A_missing_stored_value_is_no_previous_value()
    {
        NullableValue<int>.FromStored(GeneratorContext<int?>.WithPrevious(null, "v1", Modified1)).Should().Be(default(GeneratorContext<int>));
        BytesValue.FromStored(GeneratorContext<ReadOnlyMemory<byte>>.WithPrevious(ReadOnlyMemory<byte>.Empty, "v1", Modified1))
            .Should().Be(default(GeneratorContext<ReadOnlyMemory<byte>>));
        BytesValue.FromStored(GeneratorContext<ReadOnlyMemory<byte>>.WithPrevious(new byte[] { 1 }, "v1")).HasPreviousValue.Should().BeTrue();
    }

    [Fact]
    public async Task A_missing_comparer_or_generator_is_refused()
    {
        var cache = Create<string, int>("counts");

        var withoutComparer = async () => await cache.SetIfChangedAsync("a", 1, null!, Hour);
        var withoutComparerUntil = async () => await cache.SetIfChangedAsync("a", 1, null!, Clock.GetUtcNow() + Hour);
        var withoutGenerator = async () => await cache.GetOrAddAsync("a", (Func<string, GeneratorContext<int>, CancellationToken, Task<GeneratorResult<int>>>)null!);

        await withoutComparer.Should().ThrowAsync<ArgumentNullException>().WithParameterName("comparer");
        await withoutComparerUntil.Should().ThrowAsync<ArgumentNullException>().WithParameterName("comparer");
        await withoutGenerator.Should().ThrowAsync<ArgumentNullException>().WithParameterName("generator");
    }

    public void Dispose()
    {
        _services?.Dispose();
        GC.SuppressFinalize(this);
    }

    private static async Task PassComparers<TValue, TStored>(TValue value, IEqualityComparer<TValue> always, IEqualityComparer<TValue> never)
    {
        var provider = Substitute.For<ICache>();
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache(Provider).Returns(provider);
        var cache = factory.CreateCacheFrom(CacheDefinition.Create<string, TValue>("values", Provider, new PrefixCacheKeyStrategy("values")));

        await cache.SetIfChangedAsync("a", value, always, Hour);
        await cache.SetIfChangedAsync("b", value, always, DateTimeOffset.UnixEpoch);
        await cache.SetIfChangedAsync("a", value, never, Hour);

        var passed = provider.ReceivedCalls().Select(c => c.GetArguments().OfType<IEqualityComparer<TStored>>().Single()).ToArray();
        passed.Should().HaveCount(3);
        passed[1].Should().BeSameAs(passed[0]);
        var stored = (TStored)(object)value!;
        passed[0].Equals(stored, stored).Should().BeTrue();
        passed[2].Equals(stored, stored).Should().BeFalse();
    }

    private ICache<TKey, TValue> Create<TKey, TValue>(string name, CachePolicy? policy = null) =>
        Factory.CreateCacheFrom(CacheDefinition.Create<TKey, TValue>(name, Provider, new PrefixCacheKeyStrategy(name), policy));

    public sealed record Item(int Value);
}
