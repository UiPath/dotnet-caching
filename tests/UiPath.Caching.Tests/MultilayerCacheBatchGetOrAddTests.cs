using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public class MultilayerCacheBatchGetOrAddTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{

    private static readonly long[] States1 = [1L];
    private static readonly long[] States7 = [7L];
    private static readonly long[] States1And2 = [1L, 2L];
    private static readonly long[] States2And3 = [2L, 3L];
    private static readonly long[] States2Then1 = [2L, 1L];
    private static readonly long[] States1To3 = [1L, 2L, 3L];
    private static readonly string?[] AAndB = ["A", "B"];
    private static readonly string?[] AGen2Gen3 = ["A", "gen:2", "gen:3"];
    private static readonly string?[] Gen1AndGen2 = ["gen:1", "gen:2"];
    private static readonly string?[] Gen1Twice = ["gen:1", "gen:1"];
    private static readonly int[] SeededOfTen = [2, 5, 9];
    private static readonly long[] MissingOfTen = [1L, 3L, 4L, 6L, 7L, 8L, 10L];
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private readonly Dictionary<CacheKey, string?> _stored = [];
    private readonly List<long[]> _generatorCalls = [];
    private readonly List<CacheKey[]> _innerSetCalls = [];

    private ICache _innerCache = default!;
    private FillManyInner _many = default!;
    private MemoryCache _memoryCache = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private ITopicKeyStrategy _topicKeyStrategy = default!;
    private ITopicFactory _topicFactory = default!;
    private MultilayerCacheTests.ITopicProviderWithConnectionState _topicProvider = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private IChangeTokenFactory _changeTokenFactory = default!;
    private IMemoryCacheFactory _memoryCacheFactory = default!;
    private ICacheEventFactory _cacheEventFactory = default!;
    private InMemoryRedisCacheOptions _options = default!;
    private TopicKey _topicKey = default!;
    private MultilayerCache? _sut;

    private MultilayerCache Sut => _sut ??= RunTables.Track(_fixture.Create<MultilayerCache>());

    [Fact]
    public async Task Generator_receives_only_missing_states_and_runs_once()
    {
        _stored[(CacheKey)"a"] = "A";

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L), new((CacheKey)"c", 3L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _generatorCalls.Should().HaveCount(1);
        _generatorCalls[0].Should().Equal(States2And3, "only the states whose keys missed are requested");
        result.Select(r => r.Key).Should().Equal(States1To3, "results come back keyed by state, in request order");
        result.Select(r => r.Value).Should().Equal(AGen2Gen3);
    }

    [Fact]
    public async Task Large_batch_calls_the_generator_exactly_once_with_every_missing_state()
    {
        var entries = Enumerable.Range(1, 10)
            .Select(i => new KeyValuePair<CacheKey, long>((CacheKey)("k:" + i), (long)i))
            .ToArray();
        foreach (var i in SeededOfTen)
        {
            _stored[(CacheKey)("k:" + i)] = "hit:" + i;
        }

        var result = await Sut.GetOrAddAsync<string, long>(
            entries, Generate, (CachePolicy?)null, testContextAccessor.Current.CancellationToken);

        _generatorCalls.Should().HaveCount(1, "the multi-key generator runs once per call, never once per key");
        _generatorCalls[0].Should().Equal(
            MissingOfTen,
            "every missing state arrives in a single array, in request order");
        _innerSetCalls.Should().HaveCount(1, "the seven generated values are written in one batch");
        _innerSetCalls[0].Should().HaveCount(7);
        result.Should().HaveCount(10);
        result.Single(r => r.Key == 5L).Value.Should().Be("hit:5");
        result.Single(r => r.Key == 6L).Value.Should().Be("gen:6");
    }

    [Fact]
    public async Task Caller_keys_that_map_to_one_cache_key_collapse_to_a_single_entry()
    {
        _cacheKeyStrategy.GetCacheKey<string>(Arg.Any<CacheKey>()).Returns((CacheKey)"shared");

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _generatorCalls.Should().HaveCount(1);
        _generatorCalls[0].Should().Equal(States1, "the two caller keys are one cache entry, so the generator is asked once");
        _innerSetCalls.Should().HaveCount(1);
        _innerSetCalls[0].Should().Equal(new[] { (CacheKey)"shared" }, "the mapped key is written once, not once per caller key");
        result.Select(r => r.Key).Should().Equal(States1And2, "one result per distinct state");
        result.Select(r => r.Value).Should().Equal(Gen1Twice, "both states carry the one generated value");
    }

    [Fact]
    public async Task Missing_keys_are_written_to_the_inner_cache_in_one_batch()
    {
        await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _innerSetCalls.Should().HaveCount(1, "one batch write, not one per key");
        _innerSetCalls[0].Should().BeEquivalentTo(new[] { (CacheKey)"a", (CacheKey)"b" });
    }

    [Fact]
    public async Task Second_call_is_served_from_local_memory_without_touching_the_inner_cache()
    {
        var token = testContextAccessor.Current.CancellationToken;
        await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);
        _innerCache.ClearReceivedCalls();

        var result = await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Value).Should().Equal(Gen1AndGen2);
        _generatorCalls.Should().HaveCount(1, "L1 must serve the second call");
        await _innerCache.DidNotReceiveWithAnyArgs().GetCacheEntriesAsync<string>(default!, default, token);
    }

    [Fact]
    public async Task State_omitted_by_the_generator_is_not_cached()
    {
        var token = testContextAccessor.Current.CancellationToken;

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            (states, _) =>
            {
                _generatorCalls.Add(states);
                return Task.FromResult<KeyValuePair<long, string?>[]>([new(1L, "A")]);
            },
            (CachePolicy?)null,
            token);

        result.Single(r => r.Key == 2L).Value.Should().BeNull();
        _stored.Should().NotContainKey((CacheKey)"b");
        _innerSetCalls.Single().Should().Equal((CacheKey)"a");
    }

    [Fact]
    public async Task Explicit_null_is_not_written_when_CacheNullValues_is_off()
    {
        _options.CacheNullValues = false;
        _sut = null;
        var token = testContextAccessor.Current.CancellationToken;

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L)],
            (states, _) => { _generatorCalls.Add(states); return Task.FromResult<KeyValuePair<long, string?>[]>([new(1L, null)]); },
            (CachePolicy?)null,
            token);

        result.Single().Value.Should().BeNull();
        _innerSetCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task Explicit_null_is_written_when_CacheNullValues_is_on()
    {
        _options.CacheNullValues = true;
        _sut = null;
        var token = testContextAccessor.Current.CancellationToken;

        await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L)],
            (states, _) => { _generatorCalls.Add(states); return Task.FromResult<KeyValuePair<long, string?>[]>([new(1L, null)]); },
            (CachePolicy?)null,
            token);

        _innerSetCalls.Single().Should().Equal((CacheKey)"a");
    }

    [Fact]
    public async Task Duplicate_request_entries_collapse_and_order_is_preserved()
    {
        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"b", 2L), new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        result.Select(r => r.Key).Should().Equal(States2Then1);
        _generatorCalls.Single().Should().Equal(States2Then1);
    }

    [Fact]
    public async Task Two_states_sharing_one_key_are_generated_once_and_both_get_the_value()
    {
        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"shared", 1L), new((CacheKey)"shared", 2L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _generatorCalls.Single().Should().Equal(States1, "one request per distinct key, carrying the first state seen for it");
        result.Select(r => r.Key).Should().Equal(States1And2, "one result per distinct state");
        result.Select(r => r.Value).Should().Equal(Gen1Twice, "the one generated value fans out onto both states");
        _innerSetCalls.Single().Should().Equal(new[] { (CacheKey)"shared" }, "one write per distinct key");
    }

    [Fact]
    public async Task All_hits_never_invoke_the_generator()
    {
        _stored[(CacheKey)"a"] = "A";
        _stored[(CacheKey)"b"] = "B";

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            Generate,
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _generatorCalls.Should().BeEmpty();
        result.Select(r => r.Value).Should().Equal(AAndB);
    }

    [Fact]
    public async Task All_local_hits_under_the_default_key_strategy_skip_the_generator_and_the_inner_tier()
    {
        var token = await WarmLocalUnderDefaultKeysAsync();

        var result = await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Key).Should().Equal(States1And2);
        result.Select(r => r.Value).Should().Equal(Gen1AndGen2);
        _generatorCalls.Should().BeEmpty();
        await _innerCache.DidNotReceiveWithAnyArgs().GetCacheEntriesAsync<string>(default!, default, token);
    }

    [Theory]
    [InlineData(4)]
    [InlineData(16)]
    [InlineData(100)]
    public async Task All_local_hits_allocate_only_the_result_array(int count)
    {
#if DEBUG
        Assert.Skip("allocation counts are only stable in Release");
#endif
        var token = testContextAccessor.Current.CancellationToken;
        _options.CacheKeyStrategy = new DefaultCacheKeyStrategy();
        _fixture.Inject<Microsoft.Extensions.Logging.ILogger>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        var entries = Enumerable.Range(1, count)
            .Select(i => new KeyValuePair<CacheKey, long>((CacheKey)("k" + i), i))
            .ToArray();
        Func<long[], CancellationToken, Task<KeyValuePair<long, string?>[]>> generate = Generate;
        await Sut.GetOrAddAsync<string, long>(entries, generate, (CachePolicy?)null, token);
        _generatorCalls.Clear();

        var resultArrayBytes = 24L + (16L * count);
        long allocated = -1;
        for (var round = 0; round < 60 && allocated != resultArrayBytes * 100; round++)
        {
            for (var i = 0; i < 300; i++)
            {
                Hit(entries, generate, token);
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 100; i++)
            {
                Hit(entries, generate, token);
            }

            allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        }

        (allocated / 100).Should().Be(resultArrayBytes);
        _generatorCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task All_local_hits_with_a_repeated_state_collapse_it_as_the_full_path_does()
    {
        var token = await WarmLocalUnderDefaultKeysAsync();

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"b", 2L), new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Key).Should().Equal(States2Then1);
        result.Select(r => r.Value).Should().Equal("gen:2", "gen:1");
        _generatorCalls.Should().BeEmpty();
    }

    [Fact]
    public void The_large_batch_duplicate_check_distinguishes_hash_collisions_from_equal_states()
    {
        const long collidingState = 1L << 32;
        collidingState.GetHashCode().Should().Be(1L.GetHashCode());
        var entries = Enumerable.Range(1, 17)
            .Select(i => new KeyValuePair<CacheKey, long>((CacheKey)("k" + i), i))
            .Append(new((CacheKey)"other", collidingState))
            .ToArray();

        MultilayerCache.HasRepeatedState(entries).Should().BeFalse();

        entries[^1] = new(entries[^1].Key, 1L);
        MultilayerCache.HasRepeatedState(entries).Should().BeTrue();
    }

    [Fact]
    public async Task A_large_batch_of_local_hits_keeps_the_first_key_for_a_repeated_state()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _options.CacheKeyStrategy = new DefaultCacheKeyStrategy();
        var entries = Enumerable.Range(1, 17)
            .Select(i => new KeyValuePair<CacheKey, long>((CacheKey)("k" + i), i))
            .Append(new((CacheKey)"other", 1L << 32)) // This state and 1L have the same hash code.
            .ToArray();
        var expected = await Sut.GetOrAddAsync<string, long>(entries, Generate, (CachePolicy?)null, token);
        _generatorCalls.Clear();

        var result = await Sut.GetOrAddAsync<string, long>([.. entries, new((CacheKey)"other", 1L)], Generate, (CachePolicy?)null, token);

        result.Should().Equal(expected);
        _generatorCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task All_local_hits_with_two_states_on_one_key_give_both_the_value()
    {
        var token = await WarmLocalUnderDefaultKeysAsync();

        var result = await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"a", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Key).Should().Equal(States1And2);
        result.Select(r => r.Value).Should().Equal(Gen1Twice);
        _generatorCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task One_local_miss_among_hits_generates_only_the_miss()
    {
        var token = await WarmLocalUnderDefaultKeysAsync();

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"c", 3L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Value).Should().Equal("gen:1", "gen:3", "gen:2");
        _generatorCalls.Single().Should().Equal(3L);
    }

    [Fact]
    public async Task All_local_hits_with_a_cancelled_token_throw_as_the_full_path_does()
    {
        await WarmLocalUnderDefaultKeysAsync();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var act = async () => await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task All_local_hits_while_disconnected_without_local_only_are_not_served_from_memory()
    {
        _options.UseLocalOnlyWhenDisconnected = false;
        _options.ConnectionMonitorEnabled = true;
        var token = await WarmLocalUnderDefaultKeysAsync();
        _topicProvider.IsConnected.Returns(false);
        _topicProvider.OnConnectionFailed += Raise.Event();

        var result = await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);

        result.Select(r => r.Value).Should().Equal(Gen1AndGen2);
        _generatorCalls.Single().Should().Equal(States1And2, "a disconnected tier without local-only reads answers no local hit");
    }

    [Fact]
    public async Task Empty_request_short_circuits()
    {
        var token = testContextAccessor.Current.CancellationToken;

        var result = await Sut.GetOrAddAsync<string, long>([], Generate, (CachePolicy?)null, token);

        result.Should().BeEmpty();
        _generatorCalls.Should().BeEmpty();
        await _innerCache.DidNotReceiveWithAnyArgs().GetCacheEntriesAsync<string>(default!, default, token);
    }

    [Fact]
    public async Task Generator_receives_states_while_the_inner_cache_sees_mapped_keys()
    {
        _cacheKeyStrategy.GetCacheKey<string>(Arg.Any<CacheKey>())
            .Returns(c => (CacheKey)("p:" + c.Arg<CacheKey>().Name));
        _sut = null;

        var result = await Sut.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 7L)],
            (ids, _) => { _generatorCalls.Add(ids); return Task.FromResult(ids.Select(id => new KeyValuePair<long, string?>(id, "gen:" + id)).ToArray()); },
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        _generatorCalls.Single().Should().Equal(States7, "the generator sees state, never a key");
        result.Single().Key.Should().Be(7L);
        _innerSetCalls.Single().Should().Equal(new[] { (CacheKey)"p:a" }, "the inner cache is written with mapped keys");
    }

    [Fact]
    public async Task Expiration_overloads_flow_through_to_the_inner_write()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var expiration = _fixture.Create<TimeProvider>().GetUtcNow().AddMinutes(7);

        await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L)], Generate, expiration, null, token);
        await Sut.GetOrAddAsync<string, long>([new((CacheKey)"b", 2L)], Generate, TimeSpan.FromMinutes(3), null, token);

        _innerSetCalls.Should().HaveCount(2);
        _many.Calls.Count(c => c.Expiration == expiration).Should().Be(1);
    }

    [Fact]
    public async Task Non_cacheable_type_throws_before_any_io()
    {
        var token = testContextAccessor.Current.CancellationToken;

        await Assert.ThrowsAsync<NotCacheableException>(async () =>
            await Sut.GetOrAddAsync<int, long>(
                [new((CacheKey)"a", 1L)],
                (_, _) => Task.FromResult<KeyValuePair<long, int>[]>([]),
                (CachePolicy?)null,
                token));

        await _innerCache.DidNotReceiveWithAnyArgs().GetCacheEntriesAsync<int>(default!, default, token);
    }

    public ValueTask InitializeAsync()
    {
        _topicKey = _fixture.Create<string>();
        _changeTokenFactory = _fixture.Freeze<IChangeTokenFactory>();
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(_ => new TestChangeToken { ActiveChangeCallbacks = true, HasChanged = false });
        _memoryCache = new MemoryCache(Options.Create(new MemoryCacheOptions { Clock = new TimeProviderClock(_fixture.Create<TimeProvider>()) }));
        _innerCache = Substitute.For<ICache>();
        _fixture.Inject(FillManyInner.Wrap(_innerCache, out _many));
        _options = new InMemoryRedisCacheOptions
        {
            DefaultExpiration = TimeSpan.FromMinutes(10),
            EntryFactory = new TestCacheEntryFactory(),
            CacheNullValues = true,
        };

        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        _cacheKeyStrategy.GetCacheKey<string>(Arg.Any<CacheKey>()).Returns(c => c.Arg<CacheKey>());
        _options.CacheKeyStrategy = _cacheKeyStrategy;
        _topicKeyStrategy = _fixture.Create<ITopicKeyStrategy>();
        _topicKeyStrategy.GetTopicKey<string>().Returns(_topicKey);
        _options.TopicKeyStrategy = _topicKeyStrategy;
        _topicFactory = _fixture.Freeze<ITopicFactory>();
        _topicProvider = _fixture.Freeze<MultilayerCacheTests.ITopicProviderWithConnectionState>();
        _topic = _fixture.Freeze<ITopic<ICacheEvent>>();
        _topicFactory.Get(Arg.Any<string>()).Returns(_topicProvider);
        _topicProvider.Create(_topicKey).Returns(_topic);
        _topicProvider.IsConnected.Returns(true);
        _memoryCacheFactory = _fixture.Freeze<IMemoryCacheFactory>();
        _memoryCacheFactory.Get(Arg.Any<IMemoryCacheOptions>()).Returns(_ => _memoryCache);
        _fixture.Inject<IMultilayerCacheOptions>(_options);
        _fixture.Inject<IMemoryCacheOptions>(_options);
        _cacheEventFactory = _fixture.Freeze<ICacheEventFactory>();
        _cacheEventFactory.Create(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CacheEventData>(), Arg.Any<string?>())
            .Returns(c => new Broadcast.TestCacheEvent
            {
                Id = c.ArgAt<string?>(3),
                Data = c.Arg<CacheEventData>(),
                Type = c.ArgAt<string>(1),
            });

        _innerCache.GetCacheEntriesAsync<string>(Arg.Any<CacheKey[]>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(c => c.Arg<CacheKey[]>()!
                .Select(k => new KeyValuePair<CacheKey, ICacheEntry<string?>>(
                    k,
                    _stored.TryGetValue(k, out var v)
                        ? new TestCacheEntry<string?> { Value = v, Expiration = _fixture.Create<TimeProvider>().GetUtcNow().AddMinutes(10), Found = true }
                        : new TestCacheEntry<string?> { Value = null, Expiration = DateTimeOffset.MinValue }))
                .ToArray());

        _many.Answer = (keys, values, _) =>
        {
            _innerSetCalls.Add(keys);
            for (var i = 0; i < keys.Length; i++) { _stored[keys[i]] = (string?)values[i]; }
            return Array.ConvertAll(keys, _ => FillOutcome.Added);
        };

        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        _memoryCache?.Dispose();
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    /// <summary>Keys "a" and "b" in local memory under <see cref="DefaultCacheKeyStrategy"/>, which the all-local probe reads by name; the substitute strategy never reaches it.</summary>
    private async Task<CancellationToken> WarmLocalUnderDefaultKeysAsync()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _options.CacheKeyStrategy = new DefaultCacheKeyStrategy();
        await Sut.GetOrAddAsync<string, long>([new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)], Generate, (CachePolicy?)null, token);
        _generatorCalls.Clear();
        _innerCache.ClearReceivedCalls();
        return token;
    }

    private void Hit(KeyValuePair<CacheKey, long>[] entries, Func<long[], CancellationToken, Task<KeyValuePair<long, string?>[]>> generate, CancellationToken token)
    {
        var pending = Sut.GetOrAddAsync<string, long>(entries, generate, (CachePolicy?)null, token);
        if (!pending.IsCompletedSuccessfully)
        {
            throw new InvalidOperationException("The all-local batch did not complete synchronously.");
        }
    }

    private Task<KeyValuePair<long, string?>[]> Generate(long[] states, CancellationToken _)
    {
        _generatorCalls.Add(states);
        return Task.FromResult(states.Select(s => new KeyValuePair<long, string?>(s, "gen:" + s)).ToArray());
    }
}
