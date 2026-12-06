#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary><see cref="GeneratedValue{T}.Storage"/> on multilayer caches: a memory-only value stays on this node, and a value with no storage is kept nowhere.</summary>
public sealed class GeneratedStorageTests : IDisposable
{
    private const string Generated = "g";
    private const string Written = "w";

    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.Zero };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly ICache _inner = RedisLikeTier.For<ICache>();
    private readonly MultilayerCache _cache;
    private int _generatorCalls;

    public GeneratedStorageTests()
    {
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<ICacheEntry<string?>>(new TestCacheEntry<string?> { Expiration = DateTimeOffset.MinValue }));
        _inner.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        _inner.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        _cache = InMemoryMultilayer.Cache(inner: _inner, clock: _clock);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_memory_only_value_is_kept_locally_and_not_written_to_the_inner_tier()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.MemoryOnly), policy: null, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.MemoryOnly), policy: null, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(1, "the second call hit the local copy");
        InnerWrites().Should().Be(0);
    }

    [Fact]
    public async Task A_memory_only_value_lives_for_its_own_expiration()
    {
        var expiring = Producing(GeneratedStorage.MemoryOnly, TimeSpan.FromSeconds(30));
        await _cache.GetOrAddWithExpirationAsync<string>(Key, expiring, policy: null, Ct);

        _clock.Advance(TimeSpan.FromSeconds(31));
        await _cache.GetOrAddWithExpirationAsync<string>(Key, expiring, policy: null, Ct);

        _generatorCalls.Should().Be(2);
    }

    [Fact]
    public async Task A_value_with_no_storage_is_returned_and_kept_nowhere()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), policy: null, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), policy: null, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(2);
        InnerWrites().Should().Be(0);
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task By_default_the_value_is_written_to_both_tiers()
    {
        await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.Both), policy: null, Ct);

        InnerWrites().Should().Be(1);
    }

    [Fact]
    public async Task A_memory_only_value_does_not_cover_a_write_made_while_it_was_generated()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<GeneratedValue<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => { started.SetResult(); return release.Task; }, policy: null, Ct).AsTask();
        await started.Task;
        await _cache.SetAsync(Key, Written, Lifetime, policy: null, Ct);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly });

        (await pending).Should().Be(Generated, "the caller gets its generator's answer");
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written, "the write made meanwhile stays");
    }

    [Fact]
    public async Task A_value_with_no_storage_leaves_the_kept_value_for_fail_safe()
    {
        await WarmAndExpireAsync();
        await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), FailSafe, Ct);

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct)).Should().Be("v1");
    }

    [Fact]
    public async Task A_value_with_no_storage_that_skips_fail_safe_drops_the_kept_value()
    {
        await WarmAndExpireAsync();
        await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>(Generated) { Storage = GeneratedStorage.None, SkipFailSafe = true }), FailSafe, Ct);

        var act = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task The_in_memory_provider_keeps_only_memory_only_values(GeneratedStorage storage, int generatorCalls)
    {
        using var local = InMemoryMultilayer.Cache(clock: _clock);

        await local.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct);
        await local.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct);

        _generatorCalls.Should().Be(generatorCalls);
    }

    public void Dispose()
    {
        _cache.Dispose();
        GC.SuppressFinalize(this);
    }

    private static Task<GeneratedValue<string>> Throwing(CancellationToken token) =>
        Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down"));

    private async Task WarmAndExpireAsync()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>("v1", _clock.GetUtcNow() + Lifetime)), FailSafe, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
    }

    private Func<CancellationToken, Task<GeneratedValue<string>>> Producing(GeneratedStorage storage, TimeSpan? lifetime = null) => _ =>
    {
        Interlocked.Increment(ref _generatorCalls);
        return Task.FromResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + (lifetime ?? Lifetime)) { Storage = storage });
    };

    private int InnerWrites() =>
        _inner.ReceivedCalls().Count(c => c.GetMethodInfo().Name is "SetAsync" or "TryFillAsync" or "TryAddAsync");
}
