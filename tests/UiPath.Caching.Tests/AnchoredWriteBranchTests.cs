#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>The branches of the layered writes over a tier that takes the anchor: an outage keeps them local, a null value not cached removes the key, and a refused write reports failure.</summary>
public sealed class AnchoredWriteBranchTests : IDisposable
{
    private static readonly CacheKey Key = new("k");
    private static readonly CacheKey Other = new("o");
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly ICache _inner;
    private readonly IAnchoredTier _anchored;
    private readonly IConnectionState _state;
    private MultilayerCache? _cache;

    public AnchoredWriteBranchTests()
    {
        var tier = Substitute.For([typeof(ICache), typeof(IAnchoredTier), typeof(IConnectionState), typeof(IFrameTier)], []);
        _inner = (ICache)tier;
        _anchored = (IAnchoredTier)tier;
        _state = (IConnectionState)tier;
        ((IFrameTier)tier).KeepsBounds.Returns(true);
        _anchored.TakesAnchor.Returns(true);
        _state.IsConnected.Returns(true);
        _anchored.SetAsync<string?>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        _anchored.SetAsync<string?>(Arg.Any<KeyValuePair<CacheKey, string?>[]>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        _anchored.TryAddAsync<string?>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        _inner.RemoveAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        _inner.RemoveAsync<string>(Arg.Any<CacheKey[]>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<ICacheEntry<string?>>(new TestCacheEntry<string?> { Value = "inner", Expiration = _clock.GetUtcNow() + Life }));
    }

    public enum Write
    {
        Single,
        Many,
        SetMany,
        TryAdd,
        Store,
        Background,
    }

    public static TheoryData<Write> Disconnected => [Write.Single, Write.Many, Write.SetMany];

    public static TheoryData<Write> All => [.. Enum.GetValues<Write>()];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private MultilayerCache Cache => _cache ??= InMemoryMultilayer.Cache(new InMemoryCacheOptions { LocalMaxExpiration = TimeSpan.FromHours(1) }, _inner, connectionMonitor: true, clock: _clock);

    private DateTimeOffset Deadline => _clock.GetUtcNow() + Life;

    public void Dispose() => _cache?.Dispose();

    // The branch for an outage in each anchored write: the value is kept locally and nothing reaches the tier.
    [Theory]
    [MemberData(nameof(Disconnected))]
    public async Task During_an_outage_an_anchored_write_is_kept_locally_and_never_reaches_the_tier(Write write)
    {
        _ = Cache;
        _state.IsConnected.Returns(false);
        _state.OnConnectionFailed += Raise.Event<EventHandler>(_state, EventArgs.Empty);

        (await RunAsync(write, "v")).Should().BeTrue("the local tier keeps the value");

        _anchored.ReceivedCalls().Should().NotContain(c => c.GetMethodInfo().Name == "SetAsync", "the tier is down");
        (await Cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be("v", "the local copy answers, not the tier");
    }

    // The branch for a null value the cache does not keep: the key is removed and no write reaches the tier.
    [Theory]
    [MemberData(nameof(All))]
    public async Task A_null_value_on_an_anchored_write_removes_the_key_and_writes_nothing(Write write)
    {
        var done = await RunAsync(write, null);

        done.Should().Be(write != Write.TryAdd, "a removal succeeds, and an add of a value the cache cannot keep is refused");
        _anchored.ReceivedCalls().Where(c => c.GetMethodInfo().Name is "SetAsync" or "TryAddAsync").Should().NotContain(c => Names(c.GetArguments()[0]).Contains(Key.Name), "a null value not cached is never written");
        if (write != Write.TryAdd)
        {
            _inner.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "RemoveAsync", "the key is removed instead");
        }
    }

    // The error branch of each anchored write: a tier that throws makes the write report failure, and the caller sees no exception.
    [Theory]
    [MemberData(nameof(All))]
    public async Task An_anchored_write_the_tier_throws_on_reports_failure(Write write)
    {
        var down = new InvalidOperationException("down");
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _anchored.SetAsync<string?>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns<ValueTask<bool>>(_ =>
        {
            reached.TrySetResult();
            throw down;
        });
        _anchored.SetAsync<string?>(Arg.Any<KeyValuePair<CacheKey, string?>[]>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns<ValueTask<bool>>(_ => throw down);
        _anchored.TryAddAsync<string?>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns<ValueTask<bool>>(_ => throw down);

        var done = await RunAsync(write, "v");

        done.Should().Be(write == Write.Background, "a background write answers before the tier, and every awaited write reports the failure");
        if (write == Write.Background)
        {
            await reached.Task.WaitAsync(Ct);
            _anchored.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "SetAsync", "the detached write reached the tier and its failure was logged");
        }
    }

    // A refusal before the add starts faults the task, as it did while the add was an async method, on both paths.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TryAddAsync_of_a_type_the_cache_cannot_keep_faults_its_task(bool anchored)
    {
        _anchored.TakesAnchor.Returns(anchored);
        ValueTask<bool> pending = default;

        var call = () => { pending = Cache.TryAddAsync(Key, 1, Deadline, null, Ct); };

        call.Should().NotThrow("the refusal is the task's");
        await FluentActions.Awaiting(async () => await pending).Should().ThrowAsync<NotCacheableException>();
    }

    [Fact]
    public void A_new_deadline_drops_the_anchor_of_the_old_one()
    {
        var options = new AnchoredOptions(new CacheEntryOptions { Expiration = Deadline }, new WriteAnchor(_clock.GetTimestamp(), Life));

        var adopted = options.WithExpiration(Deadline + Life);

        adopted.Expiration.Should().Be(Deadline + Life);
        adopted.Anchor.IsSet.Should().BeFalse("the anchor measured the old deadline's life");
    }

    /// <summary>The key names a write call carries: one key, or the keys of its pairs.</summary>
    private static IEnumerable<string> Names(object? argument) => argument switch
    {
        CacheKey key => [key.Name],
        KeyValuePair<CacheKey, string?>[] pairs => pairs.Select(p => p.Key.Name),
        _ => [],
    };

    /// <summary>Runs one anchored write of <paramref name="value"/> under <see cref="Key"/>; true when it reports success.</summary>
    private async Task<bool> RunAsync(Write write, string? value)
    {
        KeyValuePair<CacheKey, string?>[] pairs = value is null ? [new(Key, null), new(Other, "o")] : [new(Key, value)];
        switch (write)
        {
            case Write.Single:
                return await Cache.SetAsync(Key, value, Deadline, null, Ct);
            case Write.Many:
                return await Cache.SetAsync(pairs, Deadline, null, Ct);
            case Write.SetMany:
                return (await Cache.SetManyAsync(pairs, Deadline, null, Ct)).Count == 0;
            case Write.TryAdd:
                return await Cache.TryAddAsync(Key, value, Deadline, null, Ct);
            case Write.Store:
                return await Cache.WriteAsync(Key, value, Deadline, null, Ct) == StoreOutcome.Committed || (value is null && _inner.ReceivedCalls().Any(c => c.GetMethodInfo().Name == "RemoveAsync"));
            default:
                return await Cache.SetAsync(Key, value, Deadline, new CachePolicy { BackgroundDistributedWrite = true }, Ct);
        }
    }
}
