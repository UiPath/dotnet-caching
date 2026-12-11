using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Locking;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ValidatorsRedisIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private const string Tag = "tag-a";
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly CachePolicy Policy = new() { DistributedExpiration = Life };

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly CacheKey _key = new($"validators:{Guid.NewGuid():N}");

    public enum Write
    {
        Fill,
        Set,
        Stamped,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Theory]
    [InlineData(Write.Fill, false)]
    [InlineData(Write.Fill, true)]
    [InlineData(Write.Set, false)]
    [InlineData(Write.Set, true)]
    [InlineData(Write.Stamped, false)]
    [InlineData(Write.Stamped, true)]
    public async Task A_write_with_validators_hands_on_its_anchor(Write write, bool windowed)
    {
        var policy = windowed ? FrameWriteRig.Windowed(distributed: Life) : Policy;
        var node = await NodeAsync();
        var probe = new Probe();
        var cache = write == Write.Set
            ? node.LayeredOver(UnstampedValidatorWriteForwarder.Wrap(node.Redis, probe), "unstamped", telemetry: _telemetry)
            : node.Layered;
        var sentTtls = new List<TimeSpan>();
        _rig.KeepWrittenKeysAlive(sentTtls.Add);
        DateTimeOffset deadline;
        if (write == Write.Fill)
        {
            deadline = _rig.Manual.GetUtcNow() + Life;
            await RefreshConditionallyAsync(cache, policy, (context, _) =>
            {
                _rig.Manual.StepUtc(-Life);
                return Task.FromResult(context.Modified("value", Tag));
            });
        }
        else
        {
            policy = Rehydrating(windowed);
            await SeedAsync(cache, policy);
            sentTtls.Clear();
            _rig.Manual.Advance(TimeSpan.FromSeconds(9));
            _rig.ReadTtl = () => TimeSpan.FromSeconds(1) + (windowed ? FrameWriteRig.Window : TimeSpan.Zero);
            deadline = _rig.Manual.GetUtcNow() + Life;
            await RefreshConditionallyAsync(cache, policy, (context, _) =>
            {
                if (write == Write.Set)
                {
                    probe.OnWrite = () => _rig.Manual.StepUtc(-Life);
                    return Task.FromResult(context.Modified("value", Tag, expiration: deadline));
                }

                ((MultilayerCache)cache).ConfirmedStoreStarting = () => _rig.Manual.StepUtc(-Life);
                return Task.FromResult(context.NotModified(deadline));
            });
            await FinishRehydrateAsync();
        }

        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        var frame = ReadFrame(bytes);
        frame.ETag.Should().Be(Tag);
        frame.HasWindow.Should().Be(windowed);
        if (windowed)
        {
            frame.Expiration.Should().Be(DateTimeOffset.FromUnixTimeMilliseconds(deadline.ToUnixTimeMilliseconds()));
        }

        sentTtls.Should().Equal(Life + (windowed ? FrameWriteRig.Window : TimeSpan.Zero));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_background_empty_marker_keeps_its_original_deadline_and_anchor(bool windowed, bool elapsed)
    {
        var node = await NodeAsync(cacheNullValues: true);
        var policy = Rehydrating(windowed);
        var cache = node.Layered;
        var deadline = _rig.Manual.GetUtcNow() + Life;
        var sentTtls = new List<TimeSpan>();
        _rig.KeepWrittenKeysAlive(sentTtls.Add);
        await SeedAsync(cache, policy);
        sentTtls.Clear();
        _rig.Manual.Advance(TimeSpan.FromSeconds(9));
        var window = windowed ? FrameWriteRig.Window : TimeSpan.Zero;
        _rig.ReadTtl = () => TimeSpan.FromSeconds(1) + window;

        (await RefreshConditionallyAsync(cache, policy, (context, _) =>
        {
            if (elapsed)
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(2));
            }

            _rig.Clock.AfterUtc = _ => _rig.Manual.StepUtc(-Life);
            return Task.FromResult(context.Modified(null, "empty"));
        })).Should().Be("value");
        await FinishRehydrateAsync(succeeds: !elapsed);

        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        var frame = ReadFrame(bytes);
        frame.ETag.Should().Be(elapsed ? Tag : "empty");
        if (elapsed)
        {
            sentTtls.Should().BeEmpty();
            return;
        }

        frame.Inner.IsEmpty.Should().BeTrue();
        if (windowed)
        {
            frame.Expiration.Should().Be(DateTimeOffset.FromUnixTimeMilliseconds(deadline.ToUnixTimeMilliseconds()));
        }

        sentTtls.Should().Equal(TimeSpan.FromSeconds(1) + window);
    }

    [Fact]
    public async Task A_conditionally_refreshed_value_stores_its_validators_in_Redis()
    {
        var node = await NodeAsync();
        await SeedAsync(node.Layered, Policy);
        ReadFrame((await _rig.ReadRawAsync(_key.Name)).Bytes).ETag.Should().Be(Tag);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_conditional_refresh_fill_stores_a_finite_value_and_its_ETag(bool late, bool explicitExpiration)
    {
        var node = await NodeAsync();
        var cache = node.Layered;
        var timeout = TimeSpan.FromMilliseconds(257);
        var policy = new CachePolicy
        {
            DistributedExpiration = Life,
            FailSafeEnabled = true,
            FailSafeTimeout = timeout,
            Lock = new LockProfile { DistributedLockEnabled = false },
        };
        var sentTtls = new List<TimeSpan>();
        _rig.KeepWrittenKeysAlive(sentTtls.Add);
        if (late)
        {
            await SeedAsync(cache, policy);
            _rig.Manual.Advance(Life);
            (await _rig.Db.KeyDeleteAsync(_rig.Raw(_key.Name))).Should().BeTrue();
            sentTtls.Clear();
        }

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!late)
        {
            release.SetResult();
        }

        var deadline = explicitExpiration ? _rig.Manual.GetUtcNow() + Life : (DateTimeOffset?)null;
        var request = RefreshConditionallyAsync(cache, policy, async (context, _) =>
        {
            await release.Task;
            return context.Modified("fresh", "new-tag", expiration: deadline);
        }).AsTask();

        if (late)
        {
            try
            {
                await _rig.Manual.WhenTimerAsync(() => _rig.Manual.HasTimerDueIn(timeout));
                _rig.Manual.Advance(timeout);
                (await request.WaitAsync(Ct)).Should().Be("value");
                ((MultilayerCache)cache).LateGenerations.Should().Be(1);
            }
            finally
            {
                release.SetResult();
            }

            await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"), Ct);
            _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.fail_safe.background" && e.Properties!["outcome"] == "stored");
        }
        else
        {
            (await request).Should().Be("fresh");
        }

        var frame = ReadFrame((await _rig.ReadRawAsync(_key.Name)).Bytes);
        frame.ETag.Should().Be("new-tag");
        frame.Inner.ToArray().Should().Equal(((IByteCodecCache)node.Redis).Encode("fresh", null).ToArray());
        sentTtls.Should().Equal(late ? Life - timeout : Life);
    }

    [Fact]
    public async Task Without_a_window_the_key_ttl_is_the_logical_lifetime()
    {
        var node = await NodeAsync();
        await SeedAsync(node.Layered, Policy);
        var (bytes, ttl) = await _rig.ReadRawAsync(_key.Name);
        ReadFrame(bytes).HasWindow.Should().BeFalse();
        ttl.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task With_the_gate_closed_the_plain_value_is_stored_and_the_validators_stay_local(bool closeAtSend)
    {
        var node = await NodeAsync();
        if (closeAtSend)
        {
            _rig.Pipelines.BeforeWrite = () =>
            {
                _rig.WriteGate.Close();
                return Task.CompletedTask;
            };
        }
        else
        {
            _rig.WriteGate.Close();
        }

        await SeedAsync(node.Layered, FrameWriteRig.Windowed(distributed: Life));
        await AssertPlainAsync(node);
        (await node.Layered.GetCacheEntryAsync<string>(_key, Policy, Ct)).Metadata.Should().Contain(EntryValidators.ETagKey, Tag);
    }

    [Fact]
    public async Task An_oversized_ETag_stays_local_and_is_left_out_of_the_frame()
    {
        using var logs = new TestLogs();
        var node = await NodeAsync(logs);
        var tag = new string('é', 1000);
        var modified = DateTimeOffset.FromUnixTimeMilliseconds(_rig.Manual.GetUtcNow().ToUnixTimeMilliseconds());
        await SeedAsync(node.Layered, Policy, tag, modified);

        var frame = ReadFrame((await _rig.ReadRawAsync(_key.Name)).Bytes);
        frame.ETag.Should().BeNull();
        frame.LastModified.Should().Be(modified);
        (await node.Layered.GetCacheEntryAsync<string>(_key, Policy, Ct)).Metadata.Should().Contain(EntryValidators.ETagKey, tag);

        var plainKey = new CacheKey($"validators:{Guid.NewGuid():N}");
        await SeedAsync(node.Layered, Policy, tag, key: plainKey);
        (await _rig.ReadRawAsync(plainKey.Name)).Bytes.Should().Equal(((IByteCodecCache)node.Redis).Encode("value", null).ToArray());
        logs.ETagLevels.Should().Equal(LogLevel.Warning, LogLevel.Debug);
    }

    [Fact]
    public async Task An_oversized_ETag_alone_stores_the_plain_value()
    {
        var node = await NodeAsync();
        await SeedAsync(node.Layered, Policy, new string('x', 2000));
        await AssertPlainAsync(node);
    }

    [Fact]
    public async Task An_entry_with_a_stored_lifetime_and_no_validator_stores_the_plain_value()
    {
        var node = await NodeAsync();
        await SeedAsync(node.Layered, Policy, null);
        await AssertPlainAsync(node);
    }

    [Fact]
    public async Task An_empty_ETag_is_not_written()
    {
        var node = await NodeAsync();
        await SeedAsync(node.Layered, Policy, string.Empty, _rig.Manual.GetUtcNow());
        ReadFrame((await _rig.ReadRawAsync(_key.Name)).Bytes).ETag.Should().BeNull();
    }

    [Fact]
    public async Task A_NotModified_rewrites_the_frame_with_the_same_validators()
    {
        var node = await NodeAsync();
        var policy = Rehydrating(windowed: false);
        var modified = DateTimeOffset.FromUnixTimeMilliseconds(_rig.Manual.GetUtcNow().ToUnixTimeMilliseconds());
        var sentTtls = new List<TimeSpan>();
        _rig.KeepWrittenKeysAlive(sentTtls.Add);
        await SeedAsync(node.Layered, policy, Tag, modified);
        sentTtls.Clear();
        _rig.Manual.Advance(TimeSpan.FromSeconds(9));
        _rig.ReadTtl = static () => TimeSpan.FromSeconds(1);
        var deadline = _rig.Manual.GetUtcNow() + Life;
        await RefreshConditionallyAsync(node.Layered, policy, (context, _) => Task.FromResult(context.NotModified(deadline)));
        await FinishRehydrateAsync();

        sentTtls.Should().Equal(Life);
        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        var frame = ReadFrame(bytes);
        frame.ETag.Should().Be(Tag);
        frame.LastModified.Should().Be(modified);
    }

    [Fact]
    public async Task A_conditionally_refreshed_value_with_no_expiry_stores_its_validators_on_a_key_without_a_ttl()
    {
        var node = await NodeAsync();
        var policy = FrameWriteRig.Windowed(distributed: TimeSpan.MaxValue);
        await SeedAsync(node.Layered, policy);
        var (bytes, ttl) = await _rig.ReadRawAsync(_key.Name);
        var frame = ReadFrame(bytes);
        frame.HasWindow.Should().BeFalse();
        frame.ETag.Should().Be(Tag);
        ttl.Should().BeNull();
    }

    private static CachePolicy Rehydrating(bool windowed) => new()
    {
        DistributedExpiration = Life,
        FailSafeEnabled = windowed,
        FailSafeDistributedEnabled = windowed,
        FailSafeDistributedMaxStaleAge = FrameWriteRig.Window,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions { Threshold = 0.8 },
    };

    private static EntryFrame ReadFrame(byte[]? bytes)
    {
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        return frame;
    }

    private Task<FrameWriteRig.Node> NodeAsync(ILoggerProvider? logs = null, bool cacheNullValues = false) =>
        _rig.NodeAsync(
            logs: logs,
            services: collection =>
            {
                collection.AddSingleton<IDistributedLock>(NullDistributedLock.Instance)
                    .AddSingleton<ICachingTelemetryProvider>(_telemetry);
                if (logs is not null)
                {
                    collection.AddLogging(builder => builder.SetMinimumLevel(LogLevel.Debug));
                }
            },
            layered: options => options.CacheNullValues = cacheNullValues);

    private async Task AssertPlainAsync(FrameWriteRig.Node node)
    {
        var (bytes, ttl) = await _rig.ReadRawAsync(_key.Name);
        bytes.Should().Equal(((IByteCodecCache)node.Redis).Encode("value", null).ToArray());
        ttl.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
    }

    private async Task SeedAsync(ICache cache, CachePolicy policy, string? tag = Tag, DateTimeOffset? modified = null, CacheKey? key = null) =>
        (await RefreshConditionallyAsync(cache, policy, (context, _) => Task.FromResult(context.Modified("value", tag, modified)), key)).Should().Be("value");

    private ValueTask<string?> RefreshConditionallyAsync(ICache cache, CachePolicy policy, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator, CacheKey? key = null) =>
        cache.GetOrAddAsync<string, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>>>(
            key ?? _key, generator, static (run, context, token) => run(context, token), policy, Ct);

    private async Task FinishRehydrateAsync(bool succeeds = true)
    {
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name is "uipath.caching.rehydrate.succeeded" or "uipath.caching.rehydrate.failed" or "uipath.caching.rehydrate.adopted" or "uipath.caching.rehydrate.timed_out"), Ct);
        var expected = succeeds ? "uipath.caching.rehydrate.succeeded" : "uipath.caching.rehydrate.failed";
        _telemetry.Events.Should().Contain(e => e.Name == expected);
    }

    private class UnstampedValidatorWriteForwarder : DispatchProxy
    {
        private RedisCache _inner = null!;
        private Probe _probe = null!;

        public static IUnstampedValidatorWriteTier Wrap(RedisCache inner, Probe probe)
        {
            var proxy = Create<IUnstampedValidatorWriteTier, UnstampedValidatorWriteForwarder>();
            var forwarder = (UnstampedValidatorWriteForwarder)(object)proxy;
            forwarder._inner = inner;
            forwarder._probe = probe;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            _probe.Before(targetMethod!, args ?? []);
            return targetMethod!.Invoke(_inner, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
        }
    }

    private sealed class TestLogs : ILoggerProvider, ILogger
    {
        public ConcurrentQueue<LogLevel> ETagLevels { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel is LogLevel.Warning or LogLevel.Debug;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel) && formatter(state, exception).Contains("ETag", StringComparison.Ordinal))
            {
                ETagLevels.Enqueue(logLevel);
            }
        }

        public void Dispose()
        {
        }
    }
}
