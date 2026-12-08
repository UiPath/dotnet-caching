#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using Microsoft.Extensions.Options;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary><see cref="CachePolicy.LocalExpirationOnRead"/> caps copies kept from inner reads apart from writes, and <see cref="CachePolicy.LocalJitterMaxDuration"/> spreads the local cap.</summary>
public sealed class LocalTierLifetimeTests : IDisposable
{
    private const string Value = "v";
    private const string Stored = "stored";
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

    public enum OwnWrite
    {
        FillAdded,
        ChangeFilled,
        ChangeReplaced,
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

    [Theory]
    [InlineData(OwnWrite.FillAdded, 360)]
    [InlineData(OwnWrite.FillAdded, 0)]
    [InlineData(OwnWrite.ChangeFilled, 360)]
    [InlineData(OwnWrite.ChangeFilled, 0)]
    [InlineData(OwnWrite.ChangeReplaced, 360)]
    [InlineData(OwnWrite.ChangeReplaced, 0)]
    public async Task A_value_this_node_wrote_through_a_fill_keeps_the_write_cap(OwnWrite write, int readCapMinutes)
    {
        _innerHolds = false;
        _inner.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        _inner.SetIfChangedAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<IEqualityComparer<string>>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new ChangeResult<string>(write == OwnWrite.ChangeReplaced ? ChangeOutcome.Replaced : ChangeOutcome.Filled, Value));
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = TimeSpan.FromMinutes(readCapMinutes) };
        await WriteAsync(write, policy);

        _clock.Advance(WriteCap - TimeSpan.FromMinutes(1));
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value, "this node's own write is kept for the write cap");
        _clock.Advance(TimeSpan.FromMinutes(2));
        (await _cache.GetAsync<string>("k", policy, Ct)).Should().BeNull("the written copy leaves at the write cap, not the read cap");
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

        var reads = Task.WhenAll(ReadAsync(new CachePolicy { LocalExpiration = WriteCap }), ReadAsync(new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap }));
        release.SetResult(new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + InnerLife, Found = true });

        (await reads).Should().Equal(Value, Value);
        _reads.Should().Be(2);
    }

    [Fact]
    public async Task A_get_or_add_that_lost_its_fill_keeps_the_stored_value_for_the_read_cap()
    {
        _innerHolds = false;
        _inner.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new FillResult<string>(FillOutcome.Existed, Stored, _clock.GetUtcNow() + InnerLife));
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };

        (await _cache.GetOrAddAsync<string>("k", _ => Task.FromResult<string?>(Value), policy, Ct)).Should().Be(Stored);
        await CacheWork.CompleteAsync(_cache);
        _clock.Advance(WriteCap + TimeSpan.FromMinutes(1));

        (await _cache.GetAsync<string>("k", policy, Ct)).Should().Be(Stored, "the value another writer stored is a read copy, kept past the write cap");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Reads_that_share_one_inner_read_while_the_tier_reads_as_down_keep_the_same_cap(bool starterCancels, bool joinerCancels)
    {
        var inner = RedisLikeTier.For<ICache, IConnectionState>();
        ((IConnectionState)inner).IsConnected.Returns(false);
        var release = new TaskCompletionSource<ICacheEntry<string?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => { Interlocked.Increment(ref reads); return new ValueTask<ICacheEntry<string?>>(release.Task); });
        using var cache = InMemoryMultilayer.Cache(inner: inner, connectionMonitor: true, clock: _clock);
        var disconnected = TimeSpan.FromMinutes(10);
        var writeCapOnly = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(5), LocalExpirationDisconnected = disconnected };
        var readCap = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(1), LocalExpirationOnRead = TimeSpan.FromMinutes(5), LocalExpirationDisconnected = disconnected };

        // A reader whose token cannot cancel runs the read it starts itself, and the cap is the same either way.
        var both = Task.WhenAll(ReadAsync(cache, writeCapOnly, starterCancels ? Ct : CancellationToken.None), ReadAsync(cache, readCap, joinerCancels ? Ct : CancellationToken.None));
        release.SetResult(new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + InnerLife, Found = true });
        (await both).Should().Equal(Value, Value);
        reads.Should().Be(1, "both calls share one read");

        _clock.Advance(TimeSpan.FromMinutes(6));
        await cache.GetAsync<string>("k", readCap, Ct);
        reads.Should().Be(2, "the copy leaves at the five-minute read cap both policies share, whichever call made the read");
    }

    [Theory]
    [InlineData(OwnWrite.FillAdded)]
    [InlineData(OwnWrite.ChangeFilled)]
    public async Task A_local_only_fill_draws_its_jitter_once(OwnWrite write)
    {
        using var cache = InMemoryMultilayer.Cache(clock: _clock);
        var random = new SequenceRandom(0.9, 0.1);
        cache.LocalJitterRandom = random;
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalJitterMaxDuration = TimeSpan.FromMinutes(10) };

        if (write == OwnWrite.FillAdded)
        {
            await cache.TryFillAsync("k", Value, TimeSpan.FromHours(1), policy, Ct);
        }
        else
        {
            await cache.SetIfChangedAsync("k", Value, StringComparer.Ordinal, TimeSpan.FromHours(1), policy, Ct);
        }

        random.Draws.Should().Be(1, "one draw sets both the entry's deadline and the local cap");
        _clock.Advance(WriteCap + TimeSpan.FromMinutes(5));
        (await cache.GetAsync<string>("k", policy, Ct)).Should().Be(Value, "the copy keeps its nine-minute draw, not the smaller of two draws");
    }

    [Theory]
    [InlineData(null, 30)]
    [InlineData(5, 5)]
    [InlineData(0, 0)]
    public async Task While_the_tier_reads_as_down_a_read_copy_keeps_the_smaller_of_the_disconnected_and_read_caps(int? readCapSeconds, int livesSeconds)
    {
        var inner = RedisLikeTier.For<ICache, IConnectionState>();
        ((IConnectionState)inner).IsConnected.Returns(false);
        var reads = 0;
        inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref reads);
                return new ValueTask<ICacheEntry<string?>>(new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + InnerLife, Found = true });
            });
        using var cache = InMemoryMultilayer.Cache(inner: inner, connectionMonitor: true, clock: _clock);
        var policy = new CachePolicy
        {
            LocalExpiration = WriteCap,
            LocalExpirationDisconnected = TimeSpan.FromSeconds(30),
            LocalExpirationOnRead = readCapSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
            LocalJitterMaxDuration = TimeSpan.FromMinutes(5),
        };
        await cache.GetAsync<string>("k", policy, Ct);

        if (livesSeconds > 0)
        {
            _clock.Advance(TimeSpan.FromSeconds(livesSeconds - 1));
            await cache.GetAsync<string>("k", policy, Ct);
            reads.Should().Be(1, "the copy is kept for its cap");
        }

        _clock.Advance(TimeSpan.FromSeconds(2));
        await cache.GetAsync<string>("k", policy, Ct);
        reads.Should().Be(2, "the copy leaves at its cap, with no jitter while the tier reads as down");
    }

    [Fact]
    public async Task Local_jitter_spreads_the_read_cap_within_its_bound()
    {
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = WriteCap, LocalJitterMaxDuration = TimeSpan.FromMinutes(5) };
        await ReadAllAsync(policy);

        _clock.Advance(WriteCap + TimeSpan.FromSeconds(150));
        var midway = await RereadsAsync(policy);
        _clock.Advance(TimeSpan.FromSeconds(150));
        var past = await RereadsAsync(policy);

        midway.Should().BeInRange(1, Keys - 1, "uniform jitter over 5 minutes keeps some read copies past 2.5 minutes and drops others");
        past.Should().Be(Keys - midway, "no read copy outlives the cap plus the jitter bound");
    }

    [Fact]
    public async Task Local_jitter_never_keeps_a_read_copy_past_the_entry()
    {
        _innerLife = WriteCap + TimeSpan.FromMinutes(1);
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = WriteCap, LocalJitterMaxDuration = TimeSpan.FromMinutes(5) };
        await ReadAllAsync(policy);

        _clock.Advance(_innerLife + TimeSpan.FromSeconds(1));

        (await RereadsAsync(policy)).Should().Be(Keys, "jitter adds to the cap, never to the entry's own expiration");
    }

    [Fact]
    public async Task A_batch_read_keeps_its_copies_for_the_read_cap()
    {
        var batches = 0;
        _inner.GetCacheEntriesAsync<string>(Arg.Any<CacheKey[]>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                Interlocked.Increment(ref batches);
                var keys = call.Arg<CacheKey[]>();
                var entries = keys.Select(k => new KeyValuePair<CacheKey, ICacheEntry<string?>>(k, new TestCacheEntry<string?> { Value = Value, Expiration = _clock.GetUtcNow() + InnerLife, Found = true })).ToArray();
                return new ValueTask<KeyValuePair<CacheKey, ICacheEntry<string?>>[]>(entries);
            });
        var policy = new CachePolicy { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };
        CacheKey[] keys = ["a", "b", "c"];
        await _cache.GetAsync<string>(keys, policy, Ct);

        _clock.Advance(WriteCap + TimeSpan.FromMinutes(1));
        await _cache.GetAsync<string>(keys, policy, Ct);

        batches.Should().Be(1, "every copy of the batch outlives the write cap");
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

    private static async Task<string?> ReadAsync(MultilayerCache cache, CachePolicy policy, CancellationToken token) => await cache.GetAsync<string>("k", policy, token);

    private async Task WriteAsync(OwnWrite write, CachePolicy policy)
    {
        if (write == OwnWrite.FillAdded)
        {
            await _cache.TryFillAsync("k", Value, TimeSpan.FromHours(1), policy, Ct);
        }
        else
        {
            await _cache.SetIfChangedAsync("k", Value, StringComparer.Ordinal, TimeSpan.FromHours(1), policy, Ct);
        }
    }

    private async Task ReadAllAsync(CachePolicy policy)
    {
        for (var i = 0; i < Keys; i++)
        {
            await _cache.GetAsync<string>($"k{i}", policy, Ct);
        }
    }

    private async Task<int> RereadsAsync(CachePolicy policy)
    {
        var before = _reads;
        await ReadAllAsync(policy);
        return _reads - before;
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

    private async Task<string?> ReadAsync(CachePolicy policy) => await _cache.GetAsync<string>("k", policy, Ct);
}
