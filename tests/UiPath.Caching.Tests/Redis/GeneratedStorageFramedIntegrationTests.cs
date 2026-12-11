using Microsoft.Extensions.Logging;

namespace UiPath.Caching.Tests.Redis;

/// <summary><see cref="GeneratedValue{T}.Storage"/> with entry frames: only a value for both tiers is written, and a value kept nowhere that skips fail-safe removes the expired copy a fallback would serve.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class GeneratedStorageFramedIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed();
    private static readonly TimeSpan RouteLife = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan NotFoundLife = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);

    private readonly FrameWriteRig _rig = new(fixture);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Theory]
    [InlineData(GeneratedStorage.Both, false, true)]
    [InlineData(GeneratedStorage.MemoryOnly, false, false)]
    [InlineData(GeneratedStorage.None, false, false)]
    [InlineData(GeneratedStorage.Both, true, true)]
    [InlineData(GeneratedStorage.MemoryOnly, true, false)]
    [InlineData(GeneratedStorage.None, true, false)]
    public async Task Only_a_value_for_both_tiers_is_written_as_a_frame(GeneratedStorage storage, bool layered, bool written)
    {
        var node = await _rig.NodeAsync();
        var cache = layered ? node.Layered : node.Cache;
        CacheKey key = $"framed:{Guid.NewGuid():N}";

        (await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + RouteLife) { Storage = storage }), Policy, Ct)).Should().Be("v");

        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().Be(written);
    }

    // The not-found example of choosing-a-get-or-add-overload.md, under a policy whose frames keep a stale window in Redis.
    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, false)]
    [InlineData(GeneratedStorage.None, false)]
    [InlineData(GeneratedStorage.MemoryOnly, true)]
    [InlineData(GeneratedStorage.None, true)]
    public async Task A_removed_route_does_not_come_back_after_a_not_found_that_skips_fail_safe(GeneratedStorage storage, bool layered)
    {
        var node = await _rig.NodeAsync(layered: o => o.CacheNullValues = true);
        var cache = layered ? node.Layered : node.Cache;
        CacheKey key = $"route:{Guid.NewGuid():N}";
        (await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        var notFound = await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>(null, Now + NotFoundLife) { Storage = storage, SkipFailSafe = true }), Policy, Ct);
        notFound.Should().BeNull();
        _rig.Manual.Advance(NotFoundLife + TimeSpan.FromSeconds(1));

        var act = async () => await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down")), Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the expired route in Redis was removed with the not-found answer, so no fallback serves it");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task The_expired_copy_is_removed_only_when_the_policy_keeps_one_in_Redis(bool distributed, bool removed)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"copy:{id}";
        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));
        var asked = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = distributed, FailSafeDistributedMaxStaleAge = Policy.FailSafeDistributedMaxStaleAge };

        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true }), asked, Ct)).Should().Be("v");

        (await _rig.Db.KeyExistsAsync(raw)).Should().Be(!removed);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task A_call_with_no_policy_removes_the_expired_copy_only_when_the_default_policy_keeps_one(bool distributed, bool removed)
    {
        var defaultPolicy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = distributed, FailSafeDistributedMaxStaleAge = Policy.FailSafeDistributedMaxStaleAge };
        var node = await _rig.NodeAsync(defaultPolicy: defaultPolicy);
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"nopolicy:{id}";
        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true }), null, Ct)).Should().Be("v");

        (await _rig.Db.KeyExistsAsync(raw)).Should().Be(!removed);
    }

    [Fact]
    public async Task A_removal_that_fails_is_noted_by_the_layered_cache_and_the_copy_is_refused()
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"failed:{id}";
        (await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));
        _rig.Pipelines.BeforeWrite = () => Task.FromException(new IOException("master write refused"));

        (await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true }), Policy, Ct)).Should().Be("v", "the caller keeps its value when the removal fails");
        (await _rig.Db.KeyExistsAsync(raw)).Should().BeTrue("the removal failed, so the expired copy is still in Redis");
        _rig.Manual.Advance(NotFoundLife + TimeSpan.FromSeconds(1));

        var act = async () => await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down")), Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the copy is older than the value the source gave, so no fallback serves it");
    }

    // An open breaker answers defaults and throws nothing: the removal must count that as a failure, or the copy stays adoptable with no note.
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task A_removal_the_pipeline_gave_up_is_noted_and_the_copy_is_refused(bool giveUpWrite, bool duringTheRunOnly)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"gaveup:{id}";
        (await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));
        if (!duringTheRunOnly)
        {
            _rig.Pipelines.GiveUpRead = () => true;
        }

        var kept = await node.Layered.GetOrAddWithExpirationAsync<string>(
            key,
            _ =>
            {
                // The breaker opens after the cold read, before the removal.
                _rig.Pipelines.GiveUpRead = giveUpWrite ? null : () => true;
                _rig.Pipelines.GiveUpWrite = giveUpWrite ? () => true : null;
                return Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true });
            },
            Policy,
            Ct);
        _rig.Pipelines.GiveUpRead = null;
        _rig.Pipelines.GiveUpWrite = null;

        kept.Should().Be("v");
        (await _rig.Db.KeyExistsAsync(raw)).Should().BeTrue("the pipeline gave the removal up, so the expired copy is still in Redis");
        _rig.Manual.Advance(NotFoundLife + TimeSpan.FromSeconds(1));
        var act = async () => await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down")), Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the copy is older than the value the source gave, so no fallback serves it");
    }

    // An open breaker gives up every call, so a Redis-only cache, which keeps no note, must not log a Warning for each generation.
    [Fact]
    public async Task A_removal_the_pipeline_gave_up_is_not_logged_as_a_failure_by_a_redis_only_cache()
    {
        var logs = new FailureLogs();
        var node = await _rig.NodeAsync(logs: logs);
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"redisonly:{id}";
        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));
        var before = logs.Failures.Length;

        var kept = await node.Cache.GetOrAddWithExpirationAsync<string>(
            key,
            _ =>
            {
                _rig.Pipelines.GiveUpRead = () => true;
                return Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true });
            },
            Policy,
            Ct);
        _rig.Pipelines.GiveUpRead = null;

        kept.Should().Be("v");
        (await _rig.Db.KeyExistsAsync(raw)).Should().BeTrue("the pipeline gave the removal up, so the expired copy is still in Redis");
        logs.Failures.Should().HaveCount(before, "a call the breaker gives up says nothing new about Redis, and a Warning for each generation would flood the log");
    }

    [Fact]
    public async Task A_removal_cancelled_with_the_token_of_its_run_is_noted_by_the_layered_cache_and_not_logged()
    {
        var logs = new FailureLogs();
        var node = await _rig.NodeAsync(logs: logs);
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"cancelled:{id}";
        (await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        var raw = _rig.Raw(id);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));
        using var leaving = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var before = logs.Failures.Length;
        var layered = (MultilayerCacheBase)node.Layered;
        var noted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        layered.StaleDropNoted = _ => noted.TrySetResult();
        var callerLeft = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _rig.Pipelines.BeforeWrite = async () =>
        {
            await leaving.CancelAsync();
            await callerLeft.Task.WaitAsync(WaitBound, Ct);
        };

        var act = async () => await node.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = GeneratedStorage.None, SkipFailSafe = true }), Policy, leaving.Token);

        await act.Should().ThrowAsync<OperationCanceledException>("the caller that cancelled leaves the call");
        callerLeft.SetResult();
        // The run outlives the caller that left, and makes the note when its removal ends.
        await noted.Task.WaitAsync(WaitBound, Ct);

        (await _rig.Db.KeyExistsAsync(raw)).Should().BeTrue("the cancelled removal left the expired copy in Redis");
        logs.Failures.Should().HaveCount(before, "a cancellation is not a failure of Redis");
        layered.StaleDropNoteCount.Should().Be(1, "the copy stays, so the key is noted and its copy refused");
    }

    [Fact]
    public async Task An_undefined_storage_is_refused_and_not_answered_with_the_expired_copy()
    {
        var node = await _rig.NodeAsync();
        CacheKey key = $"undefined:{Guid.NewGuid():N}";
        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + NotFoundLife) { Storage = (GeneratedStorage)3 }), Policy, Ct);

        (await act.Should().ThrowAsync<ArgumentOutOfRangeException>("a storage the cache does not define is the caller's error, which a failure fallback must not hide")).Which.ParamName.Should().Be("storage");
    }

    [Fact]
    public async Task The_checked_removal_takes_an_expired_copy_and_leaves_a_fresh_value()
    {
        var node = await _rig.NodeAsync();
        var tier = (IStaleCopyTier)node.Redis;
        var expiredId = Guid.NewGuid().ToString("N");
        CacheKey fresh = $"fresh:{Guid.NewGuid():N}";
        CacheKey expired = $"expired:{expiredId}";
        (await node.Cache.SetAsync(fresh, "v", Now + TimeSpan.FromHours(1), Policy, Ct)).Should().BeTrue();
        (await node.Cache.SetAsync(expired, "v", Now + RouteLife, Policy, Ct)).Should().BeTrue();
        var raw = _rig.Raw(expiredId);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        await tier.DropStaleCopyAsync<string>(fresh, Ct);
        await tier.DropStaleCopyAsync<string>(expired, Ct);

        (await node.Cache.ContainsAsync<string>(fresh, Ct)).Should().BeTrue("a fresh value is not an expired copy");
        (await _rig.Db.KeyExistsAsync(raw)).Should().BeFalse("the expired copy is gone from Redis");
    }

    private sealed class FailureLogs : ILoggerProvider
    {
        private readonly List<string> _failures = [];

        public string[] Failures
        {
            get
            {
                lock (_failures)
                {
                    return [.. _failures];
                }
            }
        }

        public ILogger CreateLogger(string categoryName) => new Sink(this);

        public void Dispose()
        {
        }

        private sealed class Sink(FailureLogs owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel >= LogLevel.Warning)
                {
                    lock (owner._failures)
                    {
                        owner._failures.Add(formatter(state, exception));
                    }
                }
            }
        }
    }
}
