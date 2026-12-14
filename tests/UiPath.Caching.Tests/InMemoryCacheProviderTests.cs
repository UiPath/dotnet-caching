using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Primitives;
using NSubstitute.ExceptionExtensions;
using UiPath.Caching;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;

public class InMemoryCacheProviderTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private InMemoryCacheOptions _options = default!;

    private InMemoryCacheProvider Sut { get => field ??= _fixture.Create<InMemoryCacheProvider>(); set; } = null;

    [Fact]
    public void Works_as_expected()
    {
        Sut.CreateCache().Should().BeOfType<MultilayerCache>();
        Sut.CreateHashCache().Should().BeOfType<MultilayerHashCache>();
        Sut.Name.Should().Be("InMemory");
        Sut.Enabled.Should().Be(_options.Enabled);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_cache_without_a_size_limit_warns_for_a_fail_safe_policy(bool limited)
    {
        var logger = new FailSafeLifetimeWarningTests.WarningLogger();
        _fixture.Freeze<Microsoft.Extensions.Logging.ILoggerFactory>().CreateLogger("InMemory").Returns(logger);
        _options.Enabled = true;
        _options.LocalMaxExpiration = TimeSpan.FromHours(1);
        _options.SizeLimit = limited ? 1000 : null;
        var factory = Substitute.For<ICachePolicyFactory>();
        factory.Default.Returns(new CachePolicy { FailSafeEnabled = true });
        factory.Keys.Returns([]);
        _fixture.Inject(factory);

        _ = Sut;

        logger.Warnings.Should().HaveCount(limited ? 0 : 1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Broadcast_option(bool enabled)
    {
        _options.BroadcastEnable = enabled;
        var topicFactory = _fixture.Freeze<ITopicFactory>();
        var topicProvider = _fixture.Freeze<ITopicProvider>();
        topicFactory.Get(Arg.Any<string?>())
            .Returns(topicProvider);
        var topic = _fixture.Create<ITopic<ICacheEvent>>();
        topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);
        TopicKey topicKey = _fixture.Create<string>();
        var topicCallsCount = 0;
        topicProvider.Create(topicKey)
            .ReturnsForAnyArgs(_ =>
            {
                topicCallsCount++;
                return topic;
            });
        var changeTokenFactory = _fixture.Freeze<IChangeTokenFactory>();
        var token = _fixture.Create<IChangeToken>();
        var tokenCallsCount = 0;
        changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .ReturnsForAnyArgs(_ =>
            {
                tokenCallsCount++;
                return token;
            });

        var cacheEventFactory = _fixture.Freeze<ICacheEventFactory>();
        var cacheEvent = _fixture.Create<ICacheEvent>();
        var eventCallsCount = 0;
        cacheEventFactory.Create(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CacheEventData>(), Arg.Any<string>())
            .ReturnsForAnyArgs(_ =>
            {
                eventCallsCount++;
                return cacheEvent;
            });

        var memCache = Sut.CreateCache();
        var memHashCache = Sut.CreateHashCache();
        memCache.Should().BeOfType<MultilayerCache>();
        memHashCache.Should().BeOfType<MultilayerHashCache>();
        await memCache.SetAsync(_fixture.Create<string>(), _fixture.Create<string>(), policy: null, token: testContextAccessor.Current.CancellationToken);
        var values = _fixture.Create<IDictionary<string, string?>>();
        await memHashCache.SetAsync(_fixture.Create<string>(), values, policy: null, token: testContextAccessor.Current.CancellationToken);
        if (enabled)
        {
            topicCallsCount.Should().BeGreaterThan(0);
            tokenCallsCount.Should().BeGreaterThan(0);
            eventCallsCount.Should().BeGreaterThan(0);
        }
        else
        {
            topicCallsCount.Should().Be(0);
            tokenCallsCount.Should().Be(0);
            eventCallsCount.Should().Be(0);
        }
    }


    [Fact]
    public void A_cache_that_fails_to_construct_leaves_no_statistics_registered()
    {
        _options.BroadcastEnable = true;
        _options.TrackStatistics = true;
        using var memoryCache = new MemoryCache(Options.Create(new MemoryCacheOptions { TrackStatistics = true }));
        _fixture.Freeze<IMemoryCacheFactory>().Get(Arg.Any<IMemoryCacheOptions>()).Returns(memoryCache);
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        _fixture.Inject(observable);
        _fixture.Freeze<ITopicFactory>().Get(Arg.Any<string?>()).Throws(new InvalidOperationException("boom"));

        var act = () => Sut.CreateCache();

        act.Should().Throw<InvalidOperationException>();
        ((IObservableTelemetryProvider)observable).DidNotReceiveWithAnyArgs().RegisterObservableGauge(default!, default!, default);
        ((IObservableTelemetryProvider)observable).DidNotReceiveWithAnyArgs().RegisterObservableCounter(default!, default!, default);
    }

    [Fact]
    public void Dispose_can_be_called()
    {
        _ = Sut.CreateCache();
        _ = Sut.CreateHashCache();
        Action act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _options = _fixture.Build<InMemoryCacheOptions>()
            .Without(x => x.SizeLimit)
            .Without(x => x.CompactionPercentage)
            .Without(x => x.SizeProvider)
            .Without(x => x.LocalSingleFlightEnabled)
            .Without(x => x.DistributedLockEnabled)
            .Without(x => x.CacheKeyStrategy)
            .Create();
        _fixture.Inject(Options.Create(_options));


        return ValueTask.CompletedTask;
    }
}
