using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

public class MemoryCacheSetterTests : IAsyncLifetime
{
    private const string RefreshFailed = $"Caching.{nameof(MemoryCacheSetter)}.{nameof(MemoryCacheSetter.RefreshMetadata)}.Failed";

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly TimeProvider _clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);

    /// <summary>The clock of the tests that move an entry's deadline, which advance it.</summary>
    private readonly ManualTimeProvider _moving = new();

    private IChangeTokenFactory _changeTokenFactory = default!;
    private ITopicFactory _topicFactory = default!;
    private ITopicProvider _topicProvider = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private ITopicKeyStrategy _topicKeyStrategy = default!;
    private IMemoryCache _memoryCache = default!;
    private IEventFormatterProxy<ICacheEvent> _formatter = default!;
    private ICacheEventFactory _cacheEventFactory = default!;
    private InMemoryRedisCacheOptions _options = default!;
    private TopicKey _topicKey = default!;
    private CacheKey _cacheKey = default!;
    private RecordingTelemetryProvider _telemetryProvider = default!;

    private HashLocalMemorySetter Sut { get => field ??= _fixture.Create<HashLocalMemorySetter>(); set; } = null;

    [Fact]
    public void Setter_inner_exception()
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),
            TransportId = "1234567890",
        };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(c => token, c=> throw new Exception());
        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };

        Sut.Set(x, _fixture.Create<ICacheEntry>(), _fixture.Create<Type>(), _fixture.Create<TimeSpan?>());
        token.InvokeCallbacks();
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
    }

    [Fact]
    public void Setter_emits_failure_event()
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),

        };
        bool @throw = false;
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(c =>
            {
                if (@throw)
                {
                    throw new Exception();
                }
                else
                {
                    return token;
                }
            });
        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };

        Sut.Set(x, _fixture.Create<ICacheEntry>(), _fixture.Create<Type>(), TimeSpan.FromMinutes(1));
        @throw = true;
        token.InvokeCallbacks();
        _telemetryProvider.Events.Should().ContainSingle(e =>
            e.Name == $"Caching.{nameof(MemoryCacheSetter)}.{nameof(MemoryCacheSetter.RefreshMetadata)}.Failed" &&
            e.Properties != null &&
            e.Properties["CacheKey"] == _cacheKey &&
            e.Properties["TopicKey"] == _topicKey &&
            (e.Properties["TransportId"] == null || e.Properties["TransportId"] == string.Empty));
    }

    [Fact]
    public void RefreshMetadata_swallows_NewEntry_exception_and_emits_failure_event()
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(token);

        var cacheEntity = _fixture.Create<ICacheEntry>();
        cacheEntity.NewEntry(Arg.Any<DateTimeOffset>(), Arg.Any<IDictionary<string, string?>?>())
            .Returns(_ => throw new InvalidOperationException("simulated NewEntry failure"));

        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };

        Sut.Set(x, cacheEntity, _fixture.Create<Type>(), TimeSpan.FromMinutes(1));
        Action act = () => token.InvokeCallbacks();
        act.Should().NotThrow("RefreshMetadata's catch must swallow exceptions thrown outside the inner Set call");

        _telemetryProvider.Events.Should().ContainSingle(e =>
            e.Name == $"Caching.{nameof(MemoryCacheSetter)}.{nameof(MemoryCacheSetter.RefreshMetadata)}.Failed" &&
            e.Properties != null &&
            e.Properties["CacheKey"] == _cacheKey);
    }

    [Fact]
    public void RefreshMetadata_callback_does_not_throw_when_the_telemetry_sink_refuses_the_failure_event()
    {
        var telemetry = new RefusingTelemetryProvider($"Caching.{nameof(MemoryCacheSetter)}.{nameof(MemoryCacheSetter.RefreshMetadata)}.Failed");
        _fixture.Inject<ICachingTelemetryProvider>(telemetry);
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(token);

        var cacheEntity = _fixture.Create<ICacheEntry>();
        cacheEntity.NewEntry(Arg.Any<DateTimeOffset>(), Arg.Any<IDictionary<string, string?>?>())
            .Returns(_ => throw new InvalidOperationException("simulated NewEntry failure"));

        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };

        Sut.Set(x, cacheEntity, _fixture.Create<Type>(), TimeSpan.FromMinutes(1));
        Action act = () => token.InvokeCallbacks();

        act.Should().NotThrow();
        telemetry.Exceptions.Should().Contain(RefusingTelemetryProvider.Failure);
    }

    [Fact]
    public void Setter_max_duration()
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(c => token);
        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };

        Sut.Set(x, _fixture.Create<ICacheEntry>(), _fixture.Create<Type>(), TimeSpan.FromMinutes(1));
        token.InvokeCallbacks();
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_renewed_copy_keeps_whether_the_entry_it_replaces_takes_read_marks(bool tracked)
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _fixture.Inject(_memoryCache);

        var token = new TestChangeToken
        {
            ActiveChangeCallbacks = true,
            HasChanged = false,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(c => token);
        var x = new InternalHashCacheEntryOptions()
        {
            CacheKey = _cacheKey,
            TopicKey = _topicKey,
            Expiration = _clock.GetUtcNow().AddDays(1),
        };
        var entry = new CacheEntryFactory().Create("v", _clock.GetUtcNow().AddDays(1));
        if (!tracked)
        {
            entry.Should().BeAssignableTo<ILocalEntry>().Subject.Track(false);
        }

        Sut.Set(x, entry, typeof(string), TimeSpan.FromMinutes(1));
        token.InvokeCallbacks();

        _memoryCache.TryGetValue(_cacheKey.Name, out var held).Should().BeTrue();
        held.Should().NotBeSameAs(entry);
        ((ILocalEntry)held!).IsTracked.Should().Be(tracked);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void With_DropsOnRefreshEvent_a_changed_token_sets_no_entry(bool expiration, bool metadata)
    {
        var (setter, token) = Held(drops: true);

        Change(token, expiration, metadata);

        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
        setter.Creates.Should().Be(0);
        _telemetryProvider.Events.Should().NotContain(e => e.Name == RefreshFailed);
    }

    [Fact]
    public void With_DropsOnRefreshEvent_the_callbacks_before_the_rebuild_still_run()
    {
        var changed = new List<string>();
        var peerChanged = new List<RefreshMetadataState>();
        var invalidations = new RecordingInvalidations();
        var (_, token) = Held(drops: true, changed, peerChanged, invalidations);

        Change(token, expiration: true, metadata: false);

        changed.Should().Equal(_cacheKey.Name);
        peerChanged.Should().ContainSingle().Which.CacheKey.Should().Be(_cacheKey);
        invalidations.Keys.Should().Equal(_cacheKey.Name);
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
    }

    [Fact]
    public void A_shared_copy_keeps_its_token_and_invalidation_callbacks_across_promotion()
    {
        _memoryCache = new MemoryCacheFactory(_moving, NullLoggerFactory.Instance).Get(_options);
        var tokens = new ChangeTokenFactory<byte[]>(Microsoft.Extensions.Options.Options.Create(new CacheOptions()), Substitute.For<ISerializerProxy<byte[]>>(), NullLoggerFactory.Instance, _telemetryProvider);
        var invalidations = new RecordingInvalidations();
        var repeated = new List<string>();
        var changed = new List<ICacheEntry>();
        var setter = new CountingSetter(tokens, _topicProvider, _memoryCache, _moving, _options, _telemetryProvider)
        {
            DropsOnRefreshEvent = true,
            TokenChanged = (_, entry, _) => changed.Add(entry),
            RepeatInvalidation = repeated.Add,
            Invalidations = invalidations,
        };
        var item = new CacheEntryFactory().Create("v", Options().Expiration);
        var commit = new LocalCommit();
        setter.Set(Options(), item, typeof(string), TimeSpan.FromSeconds(5), refresh: null, out _, out _, commit: commit).Should().BeTrue();
        var token = commit.State!.Token.Should().BeOfType<ChangeToken<byte[]>>().Subject;
        ((ITopicObserver<ICacheEvent>)token).Key.Should().Be(_cacheKey.Name);
        setter.TryExtend(Options(), item, commit, TimeSpan.FromMinutes(1), out _, out _).Should().BeTrue();
        _moving.Advance(TimeSpan.FromSeconds(6));
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeTrue();

        token.OnNext(new TestCacheEvent
        {
            Source = new Uri("urn:peer"),
            Data = new CacheEventData(_cacheKey.Name, new Dictionary<string, object?> { [KnownFieldNames.ExpirationKey] = Options().Expiration }),
        });

        invalidations.Keys.Should().Equal(_cacheKey.Name);
        repeated.Should().Equal(_cacheKey.Name);
        changed.Should().ContainSingle().Which.Should().BeSameAs(item);
        setter.Creates.Should().Be(0);
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
    }

    [Fact]
    public void Without_DropsOnRefreshEvent_the_entry_is_rebuilt_as_today()
    {
        var (setter, token) = Held(drops: false);
        var expiration = _clock.GetUtcNow().AddMinutes(5);

        Change(token, expiration: true, metadata: false, at: expiration);

        _memoryCache.TryGetValue(_cacheKey.Name, out var held).Should().BeTrue();
        var entry = held.Should().BeAssignableTo<ICacheEntry<string>>().Subject;
        entry.Value.Should().Be("v");
        entry.Expiration.Should().Be(expiration);
        setter.Creates.Should().Be(1);
        _telemetryProvider.Events.Should().NotContain(e => e.Name == RefreshFailed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_moved_entry_outlives_its_first_deadline_keeps_its_token_and_leaves_at_the_new_one(bool sizeLimited)
    {
        var (setter, token, item, commit) = StoredWithCommit(TimeSpan.FromSeconds(30), sizeLimited);

        setter.TryExtend(Options(), item, commit, TimeSpan.FromMinutes(10), out var deadline, out var size).Should().BeTrue();

        deadline.Should().Be(_moving.GetUtcNow().AddMinutes(10));
        size.Should().Be(setter.SizeOf(item));
        _moving.Advance(TimeSpan.FromSeconds(31));
        _memoryCache.TryGetValue(_cacheKey.Name, out var held).Should().BeTrue("the move took the entry past its first deadline");
        held.Should().BeSameAs(item);
        token.Disposed.Should().BeFalse("the entry keeps the token its first store wired");
        _changeTokenFactory.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IChangeTokenFactory.Create)).Should().Be(1);
        _moving.Advance(TimeSpan.FromMinutes(10));
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
        await token.AssertIsDisposed();
    }

    [Fact]
    public void A_move_after_the_entry_left_stores_nothing()
    {
        var (setter, _, item, commit) = StoredWithCommit(TimeSpan.FromSeconds(30));
        _memoryCache.Remove(_cacheKey.Name);

        setter.TryExtend(Options(), item, commit, TimeSpan.FromMinutes(10), out _, out _).Should().BeFalse();

        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse();
    }

    [Fact]
    public void A_move_after_another_write_took_the_key_leaves_that_write_as_it_is()
    {
        var (setter, _, item, commit) = StoredWithCommit(TimeSpan.FromSeconds(30));
        var newer = new CacheEntryFactory().Create("w", Options().Expiration);
        setter.Set(Options(), newer, typeof(string), TimeSpan.FromMinutes(1)).Should().BeTrue();

        setter.TryExtend(Options(), item, commit, TimeSpan.FromMinutes(10), out _, out _).Should().BeFalse();

        _moving.Advance(TimeSpan.FromSeconds(59));
        _memoryCache.TryGetValue(_cacheKey.Name, out var held).Should().BeTrue();
        held.Should().BeSameAs(newer);
        _moving.Advance(TimeSpan.FromSeconds(2));
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse("the newer write keeps its own deadline");
    }

    [Fact]
    public void A_move_to_a_deadline_already_passed_leaves_the_entry_as_it_was_for_a_new_store()
    {
        var (setter, token, item, commit) = StoredWithCommit(TimeSpan.FromSeconds(30));

        setter.TryExtend(Options(), item, commit, TimeSpan.Zero, out _, out _).Should().BeFalse();

        _memoryCache.TryGetValue(_cacheKey.Name, out var held).Should().BeTrue("a store would expire on insert, and it is the caller's to make");
        held.Should().BeSameAs(item);
        token.Disposed.Should().BeFalse();
        _moving.Advance(TimeSpan.FromSeconds(31));
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeFalse("the entry kept its first deadline");
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _cacheKey = _fixture.Create<string>();
        _topicKey = _fixture.Create<string>();
        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        _topicKeyStrategy = _fixture.Create<ITopicKeyStrategy>();
        _cacheKeyStrategy.GetCacheKey<string>(_cacheKey).Returns(_cacheKey);
        _topicKeyStrategy.GetTopicKey<string>().Returns(_topicKey);
        _changeTokenFactory = _fixture.Freeze<IChangeTokenFactory>();
        _memoryCache = _fixture.Freeze<IMemoryCache>();
        _telemetryProvider = new RecordingTelemetryProvider();
        _fixture.Inject<ICachingTelemetryProvider>(_telemetryProvider);

        _options = new()
        {
            DefaultExpiration = TimeSpan.FromMinutes(10),
            EntryFactory = new TestCacheEntryFactory(),
            CacheKeyStrategy = _cacheKeyStrategy,
            TopicKeyStrategy = _topicKeyStrategy,
        };
        _fixture.Inject(_clock);
        _topicFactory = _fixture.Freeze<ITopicFactory>();
        _topicProvider = _fixture.Freeze<ITopicProvider>();
        _topic = _fixture.Freeze<ITopic<ICacheEvent>>();
        _topicFactory.Get(Arg.Any<string>()).Returns(_topicProvider);
        _topicProvider.Create(_topicKey).Returns(_topic);
        _fixture.Inject(_memoryCache);
        _fixture.Inject<IMultilayerCacheOptions>(_options);
        _formatter = new CacheClearEventFormatterProxy();
        _fixture.Inject(_formatter);
        _cacheEventFactory = _fixture.Freeze<ICacheEventFactory>();
        _cacheEventFactory.Create(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CacheEventData>(), Arg.Any<string?>())
            .Returns(c =>
                new TestCacheEvent
                {
                    Id = c.ArgAt<string?>(3),
                    Data = c.Arg<CacheEventData>(),
                    Type = c.ArgAt<string>(1),
                }
            );
        return ValueTask.CompletedTask;
    }

    /// <summary>A local tier that holds <c>v</c> under the returned token; the token its rebuild would take never changes.</summary>
    private (CountingSetter Setter, TestChangeToken Token) Held(bool drops, List<string>? changed = null, List<RefreshMetadataState>? peerChanged = null, ISharedTier? invalidations = null)
    {
        _memoryCache = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        var token = new TestChangeToken { ActiveChangeCallbacks = true };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(token, new TestChangeToken { ActiveChangeCallbacks = true });
        var setter = new CountingSetter(_changeTokenFactory, _topicProvider, _memoryCache, _clock, _options, _telemetryProvider)
        {
            DropsOnRefreshEvent = drops,
            TokenChanged = changed is null ? null : (name, _, _) => changed.Add(name),
            PeerRefreshChanged = peerChanged is null ? null : peerChanged.Add,
            Invalidations = invalidations,
        };
        var options = new CacheEntryOptions { CacheKey = _cacheKey, CallerKey = _cacheKey, TopicKey = _topicKey, Expiration = _clock.GetUtcNow().AddMinutes(1) };
        PeerRefreshTarget? refresh = peerChanged is null ? null : new PeerRefreshTarget(new NoReader(), new CachePolicy());
        setter.Set(options, new CacheEntryFactory().Create("v", options.Expiration), typeof(string), TimeSpan.FromHours(1), refresh).Should().BeTrue();
        _memoryCache.TryGetValue(_cacheKey.Name, out _).Should().BeTrue();
        return (setter, token);
    }

    /// <summary>A local tier that holds <c>v</c> for <paramref name="cap"/> under the returned token, its memory-cache entry told to the returned commit.</summary>
    private (CountingSetter Setter, TestChangeToken Token, ICacheEntry Item, LocalCommit Commit) StoredWithCommit(TimeSpan cap, bool sizeLimited = false)
    {
        if (sizeLimited)
        {
            _options.SizeLimit = 1000;
        }

        _memoryCache = new MemoryCacheFactory(_moving, NullLoggerFactory.Instance).Get(_options);
        var token = new TestChangeToken { ActiveChangeCallbacks = true };
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(token, new TestChangeToken { ActiveChangeCallbacks = true });
        var setter = new CountingSetter(_changeTokenFactory, _topicProvider, _memoryCache, _moving, _options, _telemetryProvider) { DropsOnRefreshEvent = true };
        var item = new CacheEntryFactory().Create("v", Options().Expiration);
        var commit = new LocalCommit();
        setter.Set(Options(), item, typeof(string), cap, refresh: null, out _, out _, commit: commit).Should().BeTrue();
        commit.Entry.Should().NotBeNull();
        return (setter, token, item, commit);
    }

    private CacheEntryOptions Options() => new() { CacheKey = _cacheKey, CallerKey = _cacheKey, TopicKey = _topicKey, Expiration = DateTimeOffset.UnixEpoch.AddHours(1) };

    /// <summary>Changes the token as an event that carries an expiration, metadata or both changes it.</summary>
    private void Change(TestChangeToken token, bool expiration, bool metadata, DateTimeOffset? at = null)
    {
        token.Expiration = expiration ? at ?? _clock.GetUtcNow().AddMinutes(5) : null;
        token.MetadataHasChanged = metadata;
        token.Metadata = metadata ? new Dictionary<string, string?> { ["m"] = "1" } : null;
        token.HasChanged = true;
        token.InvokeCallbacks();
    }

    private sealed class RecordingInvalidations : ISharedTier
    {
        public List<string> Keys { get; } = [];

        public void Invalidated(CacheKey key) => Keys.Add(key.Name);

        public void InvalidatedAll() => throw new NotSupportedException();

        public IDisposable DemandMaster() => Fakes.NoMasterScope.Instance;
    }

    /// <summary>A refresh target no test reads through.</summary>
    private sealed class NoReader : IPeerRefreshReader
    {
        public ValueTask<PeerRead[]> ReadAsync(MultilayerCacheBase cache, CacheKey[] keys, CachePolicy policy, CancellationToken token) => throw new NotSupportedException();

        public PeerKeep Keep(MultilayerCacheBase cache, RefreshMetadataState held, PeerRead read, long mark, out object? installed) => throw new NotSupportedException();
    }

    /// <summary>Builds the rebuilt entry as the layered string cache does, and counts the rebuilds.</summary>
    private sealed class CountingSetter(IChangeTokenFactory tokens, ITopicProvider topics, IMemoryCache memoryCache, TimeProvider clock, InMemoryRedisCacheOptions options, ICachingTelemetryProvider telemetry)
        : MemoryCacheSetter("test", tokens, topics, memoryCache, NullLogger.Instance, clock, options, options, telemetry)
    {
        public int Creates { get; private set; }

        protected override ICacheEntryOptions CreateEntry(RefreshMetadataState metadataState, CancellationToken cancellationToken)
        {
            Creates++;
            return new CacheEntryOptions
            {
                CacheKey = metadataState.CacheKey,
                CallerKey = metadataState.CallerKey,
                TopicKey = metadataState.TopicKey,
                Token = cancellationToken,
                Expiration = Clock.ToDateTimeOffset(metadataState.Token.Expiration),
                Metadata = metadataState.Token.Metadata,
            };
        }
    }
}
