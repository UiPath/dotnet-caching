#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using Microsoft.Extensions.Options;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary><see cref="CachePolicy.LocalExpirationOnRead"/> caps copies kept from inner reads apart from writes, and <see cref="CachePolicy.LocalJitterMaxDuration"/> spreads the local cap.</summary>
public sealed class LocalTierLifetimeTests : IDisposable
{
    private const string Value = "v";
    private const int Keys = 50;

    private static readonly TimeSpan WriteCap = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan ReadCap = TimeSpan.FromHours(6);
    private static readonly TimeSpan InnerLife = TimeSpan.FromDays(1);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly ICache _inner = RedisLikeTier.For<ICache>();
    private readonly MultilayerCache _cache;
    private TimeSpan _innerLife = InnerLife;
    private bool _innerHolds = true;
    private int _reads;

    public LocalTierLifetimeTests()
    {
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref _reads);
                ICacheEntry<string?> entry = _innerHolds
                    ? new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + _innerLife, Found = true }
                    : new TestCacheEntry<string?> { Expiration = DateTimeOffset.MinValue };
                return new ValueTask<ICacheEntry<string?>>(entry);
            });
        _inner.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        _cache = InMemoryMultilayer.Cache(inner: _inner, clock: _clock);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_copy_kept_from_a_read_lives_for_the_read_cap_past_the_write_cap()
    {
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value);

        _clock.Advance(WriteCap + TimeSpan.FromMinutes(1));
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value);
        _reads.Should().Be(1, "the read copy outlives the write cap");

        _clock.Advance(ReadCap - WriteCap);
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value);
        _reads.Should().Be(2, "past the read cap the inner tier is read again");
    }

    [Fact]
    public async Task A_copy_kept_from_a_read_never_outlives_the_entry()
    {
        _innerLife = TimeSpan.FromHours(1);
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = TimeSpan.MaxValue };
        await _cache.GetAsync<string>("k", policy, Ct);

        _clock.Advance(TimeSpan.FromMinutes(59));
        await _cache.GetAsync<string>("k", policy, Ct);
        _reads.Should().Be(1);

        _clock.Advance(TimeSpan.FromMinutes(2));
        await _cache.GetAsync<string>("k", policy, Ct);
        _reads.Should().Be(2, "the copy lives for the entry's remaining life and no longer");
    }

    [Fact]
    public async Task Without_the_read_cap_a_read_copy_takes_the_local_expiration()
    {
        var policy = new CachePolicy { LocalExpiration = WriteCap };
        await _cache.GetAsync<string>("k", policy, Ct);

        _clock.Advance(WriteCap + TimeSpan.FromMinutes(1));
        await _cache.GetAsync<string>("k", policy, Ct);

        _reads.Should().Be(2);
    }

    [Fact]
    public async Task A_write_keeps_the_write_cap()
    {
        _innerHolds = false;
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };
        await _cache.SetAsync("k", Value, TimeSpan.FromHours(1), policy, Ct);

        _clock.Advance(WriteCap - TimeSpan.FromMinutes(1));
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value);
        _clock.Advance(TimeSpan.FromMinutes(2));
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().BeNull("the written copy left at the write cap and the inner tier holds nothing");
    }

    [Fact]
    public async Task A_get_or_add_found_in_the_inner_tier_takes_the_read_cap()
    {
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };
        (await _cache.GetOrAddAsync<string>("k", _ => Task.FromResult<string?>("generated"), policy, Ct)).Should().Be(Value);

        _clock.Advance(WriteCap + TimeSpan.FromMinutes(1));
        (await _cache.GetOrAddAsync<string>("k", _ => Task.FromResult<string?>("generated"), policy, Ct)).Should().Be(Value);

        _reads.Should().Be(1);
    }

    [Fact]
    public async Task Local_jitter_spreads_the_local_cap_within_its_bound()
    {
        _innerHolds = false;
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalJitterMaxDuration = TimeSpan.FromMinutes(5) };
        for (var i = 0; i < Keys; i++)
        {
            await _cache.SetAsync($"k{i}", Value, TimeSpan.FromHours(1), policy, Ct);
        }

        _clock.Advance(WriteCap + TimeSpan.FromSeconds(150));
        var midway = await LocalHitsAsync(policy);
        _clock.Advance(TimeSpan.FromSeconds(150));
        var past = await LocalHitsAsync(policy);

        midway.Should().BeInRange(1, Keys - 1, "uniform jitter over 5 minutes leaves some copies past 2.5 minutes and drops others");
        past.Should().Be(0, "no copy outlives the cap plus the jitter bound");
    }

    [Fact]
    public async Task Local_jitter_leaves_a_zero_cap_at_zero()
    {
        _innerHolds = false;
        var policy = new CachePolicy { LocalExpiration = TimeSpan.Zero, LocalJitterMaxDuration = TimeSpan.FromMinutes(5) };
        await _cache.SetAsync("k", Value, TimeSpan.FromHours(1), policy, Ct);

        (await _cache.GetAsync<string>("k", policy, Ct)).Should().BeNull("a zero cap keeps no local copy");
    }

    [Fact]
    public async Task Reads_under_different_read_caps_do_not_share_one_inner_read()
    {
        var release = new TaskCompletionSource<ICacheEntry<string?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => { Interlocked.Increment(ref _reads); return new ValueTask<ICacheEntry<string?>>(release.Task); });

        var shortRead = _cache.GetAsync<string>("k", new CachePolicy { LocalExpiration = WriteCap }, Ct).AsTask();
        var longRead = _cache.GetAsync<string>("k", new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap }, Ct).AsTask();
        release.SetResult(new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + InnerLife, Found = true });

        (await shortRead, await longRead).Should().Be((Value, Value));
        _reads.Should().Be(2);
    }

    [Theory]
    [InlineData(nameof(CachePolicy.LocalExpirationOnRead))]
    [InlineData(nameof(CachePolicy.LocalJitterMaxDuration))]
    public void A_negative_value_is_refused(string field)
    {
        var negative = TimeSpan.FromSeconds(-1);
        var policy = field == nameof(CachePolicy.LocalExpirationOnRead)
            ? new CachePolicy { LocalExpirationOnRead = negative }
            : new CachePolicy { LocalJitterMaxDuration = negative };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        act.Should().Throw<OptionsValidationException>().WithMessage($"*Policies['p'].{field}*");
    }

    public void Dispose()
    {
        _cache.Dispose();
        GC.SuppressFinalize(this);
    }

    private async Task<int> LocalHitsAsync(CachePolicy policy)
    {
        var hits = 0;
        for (var i = 0; i < Keys; i++)
        {
            if (await _cache.GetAsync<string>($"k{i}", policy, Ct) is not null)
            {
                hits++;
            }
        }

        return hits;
    }
}
