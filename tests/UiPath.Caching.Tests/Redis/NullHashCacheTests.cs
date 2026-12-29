namespace UiPath.Caching.Tests.Redis;

public class NullHashCacheTests(ITestContextAccessor testContextAccessor)
{

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    [Fact]
    public async Task GetOrAdd_Works()
    {
        var sut = new NullHashCache();
        IDictionary<string, TestDto?> expected = _fixture.Create<IDictionary<string, TestDto?>>();
        CacheKey cacheKey = _fixture.Create<string>();
        var actual = await sut.GetOrAddAsync(cacheKey, _ => Task.FromResult(expected), (CachePolicy?)null, testContextAccessor.Current.CancellationToken);
        actual.Should().NotBeNull();
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task TryGet_answers_absent()
    {
        IHashCache sut = new NullHashCache();
        (await sut.TryGetAsync<TestDto>("k", policy: null, testContextAccessor.Current.CancellationToken)).Outcome.Should().Be(SnapshotOutcome.Absent);

        var cancelled = async () => await sut.TryGetAsync<TestDto>("k", policy: null, new CancellationToken(canceled: true));
        await cancelled.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task GetOrAdd_TimeSpan_Works()
    {
        var sut = new NullHashCache();
        IDictionary<string, TestDto?> expected = _fixture.Create<IDictionary<string, TestDto?>>();
        CacheKey cacheKey = _fixture.Create<string>();
        var actual = await sut.GetOrAddAsync(cacheKey, _ => Task.FromResult(expected), TimeSpan.Zero, token: testContextAccessor.Current.CancellationToken);
        actual.Should().NotBeNull();
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task GetOrAdd_DateTimeOffset_Works()
    {
        var sut = new NullHashCache();
        IDictionary<string, TestDto?> expected = _fixture.Create<IDictionary<string, TestDto?>>();
        CacheKey cacheKey = _fixture.Create<string>();
        var actual = await sut.GetOrAddAsync(cacheKey, _ => Task.FromResult(expected), _time.GetUtcNow(), (CachePolicy?)null, testContextAccessor.Current.CancellationToken);
        actual.Should().NotBeNull();
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task GetOrAdd_DateTimeOffset_HashCacheSetOption_Works()
    {
        var sut = new NullHashCache();
        IDictionary<string, TestDto?> expected = _fixture.Create<IDictionary<string, TestDto?>>();
        CacheKey cacheKey = _fixture.Create<string>();
        var actual = await sut.GetOrAddAsync(cacheKey, _ => Task.FromResult(expected), expiration: _time.GetUtcNow(), setOption: HashCacheSetOption.KeyReplace, token: testContextAccessor.Current.CancellationToken);
        actual.Should().NotBeNull();
        actual.Should().BeEquivalentTo(expected);
    }
}
