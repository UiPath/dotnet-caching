using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>Conditional refresh under fail-safe on the memory-only multilayer cache: the kept value is the previous value and the fallback, and a NotModified never puts back a value that is no longer kept.</summary>
public sealed class MultilayerCacheConditionalRefreshFailSafeTests : IDisposable
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy FailSafe = new() { DistributedExpiration = Lifetime, FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.FromSeconds(30) };
    private static readonly CachePolicy SoftTimeout = CachePolicyMerger.Merge(new CachePolicy { FailSafeTimeout = TimeSpan.FromSeconds(2) }, FailSafe);
    private static readonly CacheKey Key = new("k");
    private static readonly DateTimeOffset Modified1 = new(2025, 6, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset Modified2 = new(2025, 7, 1, 0, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly List<GeneratorContext<string>> _contexts = [];
    private readonly MultilayerCache _cache;

    public MultilayerCacheConditionalRefreshFailSafeTests() => _cache = Build(new InMemoryCacheOptions());

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ICache Cache => _cache;

    private IEnumerable<EventRecord> NotModifiedEvents => _telemetry.Events.Where(e => e.Name == "uipath.caching.conditional_refresh.not_modified");

    [Fact]
    public async Task After_expiry_the_kept_value_and_its_validators_reach_the_generator()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);

        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v2")), FailSafe, Ct)).Should().Be("v2");

        var context = _contexts.Should().ContainSingle().Subject;
        context.HasPreviousValue.Should().BeTrue();
        context.PreviousValue.Should().Be("v1");
        context.ETag.Should().Be("e1");
        context.LastModified.Should().Be(Modified1);
    }

    [Fact]
    public async Task NotModified_stores_the_previous_value_with_a_fresh_expiration()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);

        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.NotModified()), FailSafe, Ct)).Should().Be("v1");

        (await Cache.GetOrAddAsync(Key, 0, Answering(_ => throw new InvalidOperationException("ran on a hit")), FailSafe, Ct)).Should().Be("v1");
        var entry = await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct);
        entry.Found.Should().BeTrue();
        entry.Expiration.Should().Be(_clock.GetUtcNow() + Lifetime);
        entry.Metadata!["etag"].Should().Be("e1", "the validators are unchanged");
        NotModifiedEvents.Should().ContainSingle()
            .Which.Properties.Should().Contain("kind", "miss").And.Contain("cache.name", KnownCacheProviderNames.InMemory);
    }

    [Fact]
    public async Task A_NotModified_saved_from_an_earlier_call_fails_without_storing()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        GeneratorResult<string> saved = default;
        var replacing = Answering(context =>
        {
            saved = context.NotModified();
            return context.Modified("v2", "e2");
        });
        await Cache.GetOrAddAsync(Key, 0, replacing, FailSafe, Ct);
        _clock.Advance(Lifetime * 2);

        var act = async () => await Cache.GetOrAddAsync(Key, 0, Answering(_ => saved), FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
        _contexts[^1].PreviousValue.Should().Be("v2");
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_retry_rejects_the_NotModified_from_its_first_context(bool removeAtStore)
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        GeneratorResult<string> saved = default;
        if (removeAtStore)
        {
            _cache.ConfirmedStoreStarting = () => _cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
        }

        async Task<GeneratorResult<string>> Generate(int state, GeneratorContext<string> context, CancellationToken token)
        {
            _contexts.Add(context);
            if (context.HasPreviousValue)
            {
                saved = context.NotModified();
                if (!removeAtStore)
                {
                    await _cache.RemoveAsync<string>(Key, token);
                }
            }

            return saved;
        }

        var act = async () => await Cache.GetOrAddAsync<string, int>(Key, 0, Generate, FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse();
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task Modified_replaces_the_value_and_the_validators()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);

        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v2", "e2", Modified2)), FailSafe, Ct)).Should().Be("v2");

        var entry = await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct);
        entry.Value.Should().Be("v2");
        entry.Metadata!["etag"].Should().Be("e2");
        _clock.Advance(Lifetime * 2);
        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v3")), FailSafe, Ct)).Should().Be("v3");
        _contexts[^1].ETag.Should().Be("e2");
        _contexts[^1].LastModified.Should().Be(Modified2);
    }

    [Fact]
    public async Task A_failing_generator_falls_back_to_the_kept_value()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);

        (await Cache.GetOrAddAsync(Key, 0, Answering(_ => throw new InvalidOperationException("down")), FailSafe, Ct)).Should().Be("v1");

        _telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.fail_safe.served")
            .Which.Properties.Should().Contain("reason", "error");
    }

    [Fact]
    public async Task SkipFailSafe_drops_the_kept_value()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v2") with { SkipFailSafe = true }), FailSafe, Ct)).Should().Be("v2");
        _clock.Advance(Lifetime * 2);

        var act = async () => await Cache.GetOrAddAsync(Key, 0, Answering(_ => throw new InvalidOperationException("down")), FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>("nothing was kept to fall back to");
        _contexts[^1].HasPreviousValue.Should().BeFalse();
    }

    [Fact]
    public async Task Past_the_soft_timeout_the_caller_gets_the_kept_value_and_a_late_NotModified_is_stored()
    {
        await WarmAsync(SoftTimeout);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var called = _clock.GetUtcNow();

        var pending = Cache.GetOrAddAsync(Key, 0, Gated(release, c => c.NotModified()), SoftTimeout, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(TimeSpan.FromSeconds(2));
        (await pending).Should().Be("v1");
        _cache.LateGenerations.Should().Be(1);

        release.SetResult();
        await _telemetry.Signal.UntilAsync(() => _cache.LateGenerations == 0, Ct);

        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"), Ct);
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.fail_safe.background" && e.Properties!["outcome"] == "stored");
        var entry = await _cache.GetCacheEntryAsync<string>(Key, SoftTimeout, Ct);
        entry.Value.Should().Be("v1");
        entry.Expiration.Should().Be(called + Lifetime, "a late value keeps the deadline its call drew, as any late value does");
        entry.Metadata!["etag"].Should().Be("e1");
    }

    [Fact]
    public async Task A_late_elapsed_NotModified_answers_a_joiner_without_reporting_a_store()
    {
        await WarmAsync(SoftTimeout);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var past = _clock.GetUtcNow().AddSeconds(-1);
        var pending = Cache.GetOrAddAsync(Key, 0, Gated(release, c => c.NotModified(past)), SoftTimeout, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        var plain = new CachePolicy { DistributedExpiration = Lifetime };
        var joined = _cache.GetOrAddAsync<string>(Key, static _ => throw new InvalidOperationException("The confirmation should answer the joiner."), plain, Ct).AsTask();
        _clock.Advance(TimeSpan.FromSeconds(2));
        (await pending).Should().Be("v1");

        release.SetResult();
        (await joined).Should().Be("v1");
        (await _cache.GetCacheEntryAsync<string>(Key, plain, Ct)).Found.Should().BeFalse();
        _telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.fail_safe.background")
            .Which.Properties.Should().Contain("outcome", "discarded");
    }

    [Fact]
    public async Task A_late_NotModified_after_a_removal_is_discarded()
    {
        await WarmAsync(SoftTimeout);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Confirms a previous value and fetches in full without one, as a conditional request does.
        var pending = Cache.GetOrAddAsync(Key, 0, Gated(release, c => c.HasPreviousValue ? c.NotModified() : c.Modified("fetched")), SoftTimeout, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(TimeSpan.FromSeconds(2));
        (await pending).Should().Be("v1");

        await _cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();
        await _telemetry.Signal.UntilAsync(() => _cache.LateGenerations == 0, Ct);
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"), Ct);

        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.fail_safe.background" && e.Properties!["outcome"] == "discarded");
        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v2")), SoftTimeout, Ct)).Should().Be("v2");
        _contexts[^1].HasPreviousValue.Should().BeFalse("the removal dropped the kept value and the late NotModified did not put it back");
    }

    [Fact]
    public async Task During_the_cooldown_the_generator_does_not_run()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        (await Cache.GetOrAddAsync(Key, 0, Answering(_ => throw new InvalidOperationException("down")), FailSafe, Ct)).Should().Be("v1");
        var calls = _contexts.Count;

        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v2")), FailSafe, Ct)).Should().Be("v1");

        _contexts.Should().HaveCount(calls);
    }

    [Fact]
    public async Task A_NotModified_whose_previous_value_was_removed_meanwhile_runs_the_generator_again_with_no_previous_value()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = Cache.GetOrAddAsync(Key, 0, FirstGated(started, release, c => c.NotModified(), c => c.Modified("v2")), FailSafe, Ct).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await _cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();

        (await call).Should().Be("v2");
        _contexts.Should().HaveCount(2);
        _contexts[0].HasPreviousValue.Should().BeTrue();
        _contexts[1].HasPreviousValue.Should().BeFalse();
        (await _cache.GetAsync<string>(Key, FailSafe, Ct)).Should().BeNull("the key was removed during the call, as over a shared tier");
        NotModifiedEvents.Should().ContainSingle();
    }

    [Fact]
    public async Task A_NotModified_whose_previous_value_a_write_replaced_meanwhile_runs_the_generator_again()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = Cache.GetOrAddAsync(Key, 0, FirstGated(started, release, c => c.NotModified(), c => c.Modified("v2")), FailSafe, Ct).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        (await _cache.SetAsync(Key, "written", Lifetime, FailSafe, Ct)).Should().BeTrue();
        release.SetResult();

        (await call).Should().Be("v2", "the confirmed value is no longer the one kept");
        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse();
    }

    [Fact]
    public async Task A_second_NotModified_with_no_previous_value_fails_the_call()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = Cache.GetOrAddAsync(Key, 0, FirstGated(started, release, c => c.NotModified(), c => c.NotModified()), FailSafe, Ct).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await _cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();

        await call.Invoking(c => c).Should().ThrowAsync<InvalidOperationException>();
        _contexts.Should().HaveCount(2);
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_removal_between_the_generators_answer_and_the_store_runs_the_generator_again()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        _cache.ConfirmedStoreStarting = () =>
        {
            _cache.ConfirmedStoreStarting = null;
            _cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
        };
        var calls = 0;

        var value = await Cache.GetOrAddAsync(Key, 0, Answering(c => ++calls == 1 ? c.NotModified() : c.Modified("v2")), FailSafe, Ct);

        value.Should().Be("v2", "the caller never gets the confirmed value once it is no longer kept");
        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse();
        (await _cache.GetAsync<string>(Key, FailSafe, Ct)).Should().Be("v2");
    }

    [Fact]
    public async Task A_removal_before_the_store_whose_second_generation_fails_fails_the_call()
    {
        await WarmAsync();
        _clock.Advance(Lifetime * 2);
        _cache.ConfirmedStoreStarting = () =>
        {
            _cache.ConfirmedStoreStarting = null;
            _cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
        };
        var calls = 0;

        var act = async () => await Cache.GetOrAddAsync(Key, 0, Answering(c => ++calls == 1 ? c.NotModified() : throw new InvalidOperationException("second")), FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("second");
        calls.Should().Be(2);
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_joiner_without_fail_safe_fetches_its_own_value_when_the_late_confirmation_is_refused()
    {
        await WarmAsync(SoftTimeout);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var plain = new CachePolicy { DistributedExpiration = Lifetime };
        var starter = Cache.GetOrAddAsync(Key, 0, Gated(release, c => c.NotModified()), SoftTimeout, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        var joined = Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("joined-own")), plain, Ct).AsTask();
        joined.IsCompleted.Should().BeFalse();
        _clock.Advance(TimeSpan.FromSeconds(2));
        (await starter).Should().Be("v1");
        _cache.LateStoreStarting = () => _cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();

        release.SetResult();
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"), Ct);
        (await joined).Should().Be("joined-own");
        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse();
        (await _cache.GetAsync<string>(Key, plain, Ct)).Should().Be("joined-own");
    }

    [Fact]
    public async Task A_joiner_rejects_a_NotModified_from_its_first_attempt_after_two_overtaken_fallbacks()
    {
        await _cache.SetAsync(Key, "initial", Lifetime, FailSafe, Ct);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var starter = Cache.GetOrAddAsync(Key, 0, Gated(release, _ => throw new InvalidOperationException("first fallback")), FailSafe, Ct).AsTask();
        GeneratorResult<string> saved = default;
        var answer = Answering(context =>
        {
            if (context.PreviousValue == "v1")
            {
                saved = context.NotModified();
                throw new InvalidOperationException("second fallback");
            }

            context.PreviousValue.Should().Be("v2");
            return saved;
        });
        var joined = Cache.GetOrAddAsync(Key, 0, answer, FailSafe, Ct).AsTask();

        var fallbacks = 0;
        _telemetry.EventRecorded += record =>
        {
            if (record.Name == "uipath.caching.fail_safe.served" && ++fallbacks <= 2)
            {
                // Replace the kept value after it was chosen but before it reaches the joiner.
                _cache.SetAsync(Key, $"v{fallbacks}", Lifetime, FailSafe, Ct).AsTask().GetAwaiter().GetResult();
                _clock.Advance(Lifetime * 2);
            }
        };
        joined.IsCompleted.Should().BeFalse();
        release.SetResult();

        (await starter).Should().Be("initial");
        var act = async () => await joined;
        await act.Should().ThrowAsync<InvalidOperationException>();
        _contexts.Select(context => context.PreviousValue).Should().Equal("initial", "v1", "v2");
        fallbacks.Should().Be(2);
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task An_elapsed_NotModified_whose_value_was_removed_before_the_store_fetches_a_fresh_value()
    {
        var clock = new HookedClock(_clock);
        using var cache = Build(new InMemoryCacheOptions(), clock);
        await ((ICache)cache).GetOrAddAsync(Key, 0, Answering(c => c.Modified("v1")), FailSafe, Ct);
        _contexts.Clear();
        _clock.Advance(Lifetime * 2);
        var removed = false;
        var past = _clock.GetUtcNow().AddSeconds(-1);

        var generator = Answering(c =>
        {
            if (!c.HasPreviousValue)
            {
                return c.Modified("v2");
            }

            clock.OnNow = () =>
            {
                if (Environment.StackTrace.Contains("StoreConditionallyRefreshedAsync", StringComparison.Ordinal))
                {
                    clock.OnNow = null;
                    cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
                    removed = true;
                }
            };
            return c.NotModified(past);
        });
        var value = await ((ICache)cache).GetOrAddAsync(Key, 0, generator, FailSafe, Ct);

        removed.Should().BeTrue();
        value.Should().Be("v2");
        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse();
    }

    [Fact]
    public async Task A_late_NotModified_whose_value_is_replaced_before_the_write_is_discarded()
    {
        await WarmAsync(SoftTimeout);
        _clock.Advance(Lifetime * 2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pending = Cache.GetOrAddAsync(Key, 0, Gated(release, c => c.NotModified(_clock.GetUtcNow().AddHours(1))), SoftTimeout, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(TimeSpan.FromSeconds(2));
        (await pending).Should().Be("v1");
        _cache.LateStoreStarting = () => _cache.SetAsync(Key, "written", Lifetime, SoftTimeout, Ct).AsTask().GetAwaiter().GetResult();
        release.SetResult();
        await _telemetry.Signal.UntilAsync(() => _cache.LateGenerations == 0, Ct);
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"), Ct);

        _contexts.Should().ContainSingle().Which.PreviousValue.Should().Be("v1");
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.fail_safe.background" && e.Properties!["outcome"] == "discarded");
        var entry = await _cache.GetCacheEntryAsync<string>(Key, SoftTimeout, Ct);
        entry.Value.Should().Be("written");
        entry.Expiration.Should().BeBefore(_clock.GetUtcNow().AddHours(1), "the late NotModified was not stored");
    }

    public void Dispose() => _cache.Dispose();

    /// <summary>Stores v1 with its validators; the contexts recorded so far are cleared.</summary>
    private async Task WarmAsync(CachePolicy? policy = null)
    {
        (await Cache.GetOrAddAsync(Key, 0, Answering(c => c.Modified("v1", "e1", Modified1)), policy ?? FailSafe, Ct)).Should().Be("v1");
        _contexts.Clear();
    }

    private Func<int, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> Answering(Func<GeneratorContext<string>, GeneratorResult<string>> answer) =>
        (_, context, _) =>
        {
            _contexts.Add(context);
            return Task.FromResult(answer(context));
        };

    private Func<int, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> Gated(TaskCompletionSource release, Func<GeneratorContext<string>, GeneratorResult<string>> answer) =>
        async (_, context, _) =>
        {
            _contexts.Add(context);
            await release.Task;
            return answer(context);
        };

    /// <summary>The first call signals, waits for the release and answers with <paramref name="first"/>; later calls answer at once with <paramref name="then"/>.</summary>
    private Func<int, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> FirstGated(TaskCompletionSource started, TaskCompletionSource release, Func<GeneratorContext<string>, GeneratorResult<string>> first, Func<GeneratorContext<string>, GeneratorResult<string>> then)
    {
        var calls = 0;
        return async (_, context, _) =>
        {
            _contexts.Add(context);
            if (++calls > 1)
            {
                return then(context);
            }

            started.SetResult();
            await release.Task;
            return first(context);
        };
    }

    private MultilayerCache Build(InMemoryCacheOptions options, TimeProvider? clock = null)
    {
        clock ??= _clock;
        options.TrackStatistics = false;
        return RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemory,
            NullCache.Instance,
            new MemoryCacheFactory(clock, NullLoggerFactory.Instance),
            NullChangeTokenFactory.Instance,
            NullTopicFactory.Instance,
            NullCacheEventFactory.Instance,
            _telemetry,
            options,
            options,
            new CacheOptions { KeyNamespace = "test" },
            distributedLock: NullDistributedLock.Instance,
            policyFactory: NullCachePolicyFactory.Instance,
            clock: clock,
            logger: NullLogger.Instance));
    }

    private sealed class HookedClock(ManualTimeProvider inner) : TimeProvider
    {
        public Action? OnNow { get; set; }

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override DateTimeOffset GetUtcNow()
        {
            OnNow?.Invoke();
            return inner.GetUtcNow();
        }

        public override long GetTimestamp() => inner.GetTimestamp();
    }
}
