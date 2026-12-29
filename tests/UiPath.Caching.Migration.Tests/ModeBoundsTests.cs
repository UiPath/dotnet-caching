using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;

namespace UiPath.Caching.Migration.Tests;

public sealed class ModeBoundsTests : RouterTestBase
{
    [Fact]
    public async Task A_factory_that_never_returns_lets_the_router_resolve_in_bypass_within_the_bound_and_dispose_in_time()
    {
        var node = await StartBoundedAsync(_ => new TaskCompletionSource<LibraryParts>().Task);

        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        node.Router.ModeReason.Should().Be(RouterModeReason.LibraryUnavailable);
        await node.Cache.TryGetAsync("k", Ct);
        node.SourceBackend.Reads.Should().Be(1);

        await node.StartDispose().WaitAsync(Ct);
    }

    [Fact]
    public async Task The_start_bound_can_expire_before_the_factory_is_entered()
    {
        var bypass = new TestFlag(true);
        var startup = new SignalingTimeProvider(Clock);
        var bound = TimeSpan.FromMilliseconds(375);
        var poll = TimeSpan.FromMilliseconds(10);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var node = NewNode(
            bypass: bypass.ReadAsync,
            bypassInterval: poll,
            lazyLibraryAsync: _ =>
            {
                entered.TrySetResult();
                return Task.FromResult(Parts(new FakeMigrationCache()));
            },
            startBound: bound,
            time: startup);

        await node.Time.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
        bypass.Value = false;
        await PollFlagAsync(node, poll);
        var starting = Task.Run(node.Core.Start, Ct);
        await startup.WaitForTimerWhileRunningAsync(bound, starting, Ct);
        starting.IsCompleted.Should().BeFalse();
        startup.Advance(bound);
        await starting.WaitAsync(Ct);

        entered.Task.IsCompleted.Should().BeFalse();
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        await node.Cache.TryGetAsync("k", Ct);
        node.SourceBackend.Reads.Should().Be(1);
    }

    [Fact]
    public async Task A_factory_that_blocks_its_thread_holds_up_neither_creation_nor_dispose()
    {
        using var release = new ManualResetEventSlim();
        var node = await StartBoundedAsync(token =>
        {
            release.Wait(token);
            return Task.FromResult(Parts(new FakeMigrationCache()));
        });

        try
        {
            node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
            await node.StartDispose().WaitAsync(Ct);
        }
        finally
        {
            release.Set();
        }
    }

    [Fact]
    public async Task A_result_that_arrives_after_the_stop_is_released_and_never_attached()
    {
        var late = new TaskCompletionSource<LibraryParts>();
        var hosted = new FakeHostedService();
        var node = await StartBoundedAsync(_ => late.Task);
        await node.StartDispose().WaitAsync(Ct);

        late.SetResult(Parts(new FakeMigrationCache(), [hosted]));

        await hosted.StopCalled.Task.WaitAsync(Ct);
        hosted.Stopped.Should().Be(1);
        Bus.Subscriptions.Should().Be(0, "the late stack was never attached");
    }

    [Fact]
    public async Task The_start_signal_stays_open_until_the_library_starts_and_then_stays_complete()
    {
        var gate = new TaskCompletionSource<LibraryParts>();
        var node = await StartBoundedAsync(_ => gate.Task);
        var waiting = node.Router.WaitUntilStartedAsync(Ct);
        var left = NextMode(node);

        waiting.IsCompleted.Should().BeFalse("the library has not started");
        gate.SetResult(Parts(new FakeMigrationCache()));
        await left.WaitAsync(Ct);

        await waiting.WaitAsync(Ct);
        node.Router.WaitUntilStartedAsync(Ct).IsCompletedSuccessfully.Should().BeTrue("a wait after the start has nothing to wait for");
    }

    [Fact]
    public async Task The_start_signal_is_complete_for_a_router_that_started_within_the_bound()
    {
        var node = NewNode(lazyLibraryAsync: _ => Task.FromResult(Parts(new FakeMigrationCache())));

        await WaitForLibraryAsync(node.Router, Ct);

        node.Router.WaitUntilStartedAsync(Ct).IsCompletedSuccessfully.Should().BeTrue("no mode change is raised when the router started before the app looked");
    }

    [Fact]
    public async Task The_start_signal_ends_with_a_cancellation_when_the_caller_cancels_or_the_router_stops_first()
    {
        var node = await StartBoundedAsync(_ => new TaskCompletionSource<LibraryParts>().Task);
        using var caller = new CancellationTokenSource();
        var cancelled = node.Router.WaitUntilStartedAsync(caller.Token);
        var stopped = node.Router.WaitUntilStartedAsync(CancellationToken.None);

        await caller.CancelAsync();
        await cancelled.Awaiting(w => w).Should().ThrowAsync<OperationCanceledException>();
        stopped.IsCompleted.Should().BeFalse("the other wait has neither a start nor a stop");
        await node.StartDispose().WaitAsync(Ct);

        await stopped.Awaiting(w => w).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task The_start_signal_ends_when_the_stop_begins_whatever_a_later_stop_step_does()
    {
        var node = await StartBoundedAsync(_ => new TaskCompletionSource<LibraryParts>().Task);
        var waiting = node.Router.WaitUntilStartedAsync(CancellationToken.None);

        node.Core.BeginStop();

        (await waiting.Awaiting(w => w).Should().ThrowAsync<OperationCanceledException>("a stop step after this one may throw, and the wait must not depend on it")).Which.CancellationToken.IsCancellationRequested.Should().BeTrue("a caller filtering on its own cancellation sees it");
    }

    [Fact]
    public async Task The_start_signal_after_a_dispose_is_cancelled_when_the_library_never_started_and_complete_when_it_had()
    {
        var never = await StartBoundedAsync(_ => new TaskCompletionSource<LibraryParts>().Task);
        await never.StartDispose().WaitAsync(Ct);

        var late = never.Router.WaitUntilStartedAsync(Ct);

        await late.Awaiting(w => w).Should().ThrowAsync<OperationCanceledException>("a late call during shutdown ends at once and does not throw from the stop token");

        var started = NewNode(lazyLibraryAsync: _ => Task.FromResult(Parts(new FakeMigrationCache())));
        await WaitForLibraryAsync(started.Router, Ct);
        await started.StartDispose().WaitAsync(Ct);

        started.Router.WaitUntilStartedAsync(Ct).IsCompletedSuccessfully.Should().BeTrue("a start that came first stays complete");
    }

    [Fact]
    public async Task The_start_signal_stays_open_after_a_failed_start_and_completes_with_the_retry()
    {
        var clock = new SignalingTimeProvider(Clock);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var attempts = 0;
        core.UseLibrary(_ => Interlocked.Increment(ref attempts) == 1 ? throw new InvalidOperationException("no library") : Task.FromResult(Parts(new FakeMigrationCache())));
        router.Start();

        try
        {
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);

            waiting.IsCompleted.Should().BeFalse("the first attempt failed");
            await clock.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
            Clock.Advance(TimeSpan.FromSeconds(1));
            await waiting.WaitAsync(Ct);
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_stays_open_when_a_cache_cannot_attach_and_completes_once_the_retry_attaches_all()
    {
        var clock = new SignalingTimeProvider(Clock);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache())));
        Bus.FailCreate = new InvalidOperationException("topic");
        Bus.FailCreateFor = "first";
        router.Start();

        try
        {
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);

            waiting.IsCompleted.Should().BeFalse("the factory returned but the cache could not attach, so the library is not started");
            Bus.FailCreate = null;
            await clock.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
            Clock.Advance(TimeSpan.FromSeconds(1));
            await waiting.WaitAsync(Ct);
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_reports_the_last_failure_when_every_start_keeps_failing_for_the_bound()
    {
        var clock = new SignalingTimeProvider(Clock);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var failure = new InvalidOperationException("no library");
        core.UseLibrary(_ => throw failure);
        router.Start();

        try
        {
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);

            waiting.IsCompleted.Should().BeFalse("the bound has not passed");
            clock.Advance(RouterCore.StartWaitBound);

            var thrown = await waiting.Awaiting(w => w).Should().ThrowAsync<InvalidOperationException>();
            thrown.Which.InnerException.Should().BeSameAs(failure);
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_keeps_waiting_past_the_bound_when_no_start_has_failed_and_logs_it()
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        core.UseLibrary(_ =>
        {
            entered.TrySetResult();
            return new TaskCompletionSource<LibraryParts>().Task;
        });

        // The start gives up waiting for the first attempt after its own bound.
        var starting = Task.Run(router.Start, Ct);

        try
        {
            await entered.Task.WaitAsync(Ct);
            await clock.AdvanceUntilAsync(starting, TimeSpan.FromSeconds(1), Ct);
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);

            clock.Advance(RouterCore.StartWaitBound);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);
            core.NoteStartPending();

            waiting.IsCompleted.Should().BeFalse("nothing failed, so a late start is a wait and not a fault");
            logger.Entries.Where(e => e.Level == LogLevel.Warning && e.Message.Contains("start attempt has not returned")).Should().ContainSingle("a start that hangs is not silent, and is said once");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_reports_no_failure_from_before_a_bypass_flag_turned_on_and_completes_when_it_clears()
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var flag = new TestFlag();
        var interval = TimeSpan.FromMilliseconds(500);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger) { BypassFlag = new PolledFlag(flag.ReadAsync, interval, clock) };
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var attempts = 0;
        core.UseLibrary(_ => Interlocked.Increment(ref attempts) == 1 ? throw new InvalidOperationException("no library") : Task.FromResult(Parts(new FakeMigrationCache())));
        router.Start();

        try
        {
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);
            waiting.IsCompleted.Should().BeFalse("the first attempt failed");
            await ChangeFlagAsync(core, flag, true, clock, interval);

            // The retry finds the flag on and tries nothing, so the failure it left is no longer what is happening.
            clock.Advance(interval);
            await clock.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
            clock.Advance(RouterCore.StartWaitBound);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);

            waiting.IsCompleted.Should().BeFalse("the flag keeps the start off, so the old failure is not reported");
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("bypass flag keeps the library off"));
            await ChangeFlagAsync(core, flag, false, clock, interval);
            await clock.AdvanceUntilAsync(waiting, TimeSpan.FromSeconds(1), Ct);
            attempts.Should().Be(2, "only the attempt after the flag cleared ran again");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_reports_no_failure_from_before_a_bypass_flag_while_the_retry_delay_is_longer_than_the_bound()
    {
        var clock = new SignalingTimeProvider(Clock);
        var flag = new TestFlag();
        var interval = TimeSpan.FromMilliseconds(500);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance) { BypassFlag = new PolledFlag(flag.ReadAsync, interval, clock) };
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => throw new InvalidOperationException("no library"));
        router.Start();

        try
        {
            // Every failed start doubles the wait for the next, up to a minute, which is longer than the bound.
            foreach (var seconds in new[] { 1, 2, 4, 8, 16, 32 })
            {
                await clock.WaitForDelayAsync(TimeSpan.FromSeconds(seconds), Ct);
                clock.Advance(TimeSpan.FromSeconds(seconds));
            }

            await clock.WaitForDelayAsync(TimeSpan.FromSeconds(60), Ct);
            await ChangeFlagAsync(core, flag, true, clock, interval);
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);

            clock.Advance(RouterCore.StartWaitBound);
            await clock.WaitForTimerAsync(RouterCore.StartWaitBound, Ct);

            waiting.IsCompleted.Should().BeFalse("the start loop is asleep for a minute and has not seen the flag, but the flag keeps the start off, so the failure from before it is not reported");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_start_that_fails_after_the_bypass_flag_turned_on_leaves_no_failure_once_the_flag_clears()
    {
        var clock = new SignalingTimeProvider(Clock);
        var flag = new TestFlag();
        var interval = TimeSpan.FromMilliseconds(100);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance) { BypassFlag = new PolledFlag(flag.ReadAsync, interval, clock) };
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        var failures = 0;
        core.StartFailed += _ =>
        {
            if (Interlocked.Increment(ref failures) == 2)
            {
                failed.TrySetResult();
            }
        };
        core.UseLibrary(async cancellationToken =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 2)
            {
                entered.TrySetResult();
                await release.Task;
            }

            // A third attempt, once the flag clears, hangs: its outcome is not what the test reads.
            if (attempt > 2)
            {
                await new TaskCompletionSource().Task.WaitAsync(cancellationToken);
            }

            throw new InvalidOperationException("no library");
        });

        // The first attempt fails at once, so the start returns and the flag is watched before the retry begins.
        router.Start();

        try
        {
            await clock.WaitForDelayAsync(TimeSpan.FromSeconds(1), Ct);
            clock.Advance(TimeSpan.FromSeconds(1));
            await entered.Task.WaitAsync(Ct);
            await ChangeFlagAsync(core, flag, true, clock, interval);
            release.SetResult();
            await failed.Task.WaitAsync(Ct);
            await ChangeFlagAsync(core, flag, false, clock, interval);

            core.LastStartFailure.Should().BeNull("the attempt ended while the flag asked for no library, so its failure is not what is happening once the flag clears");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_reports_no_failure_when_the_bypass_flag_turns_on_and_off_during_the_retry_delay()
    {
        var clock = new SignalingTimeProvider(Clock);
        var flag = new TestFlag();
        var interval = TimeSpan.FromMilliseconds(100);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance) { BypassFlag = new PolledFlag(flag.ReadAsync, interval, clock) };
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        var attempts = 0;
        core.UseLibrary(_ => Interlocked.Increment(ref attempts) == 1 ? throw new InvalidOperationException("no library") : Task.FromResult(Parts(new FakeMigrationCache())));
        router.Start();

        try
        {
            await clock.WaitForDelayAsync(TimeSpan.FromSeconds(1), Ct);

            // Two polls of 100 ms each, so the 1 s retry delay has not ended.
            await StepFlagAsync(core, flag, true, clock, interval);
            await StepFlagAsync(core, flag, false, clock, interval);

            core.LastStartFailure.Should().BeNull("the flag was on since the failed attempt, so the retry delay ends with nothing left to report");
            attempts.Should().Be(1, "the retry delay has not ended");
            var waiting = router.WaitUntilStartedAsync(CancellationToken.None);
            await clock.AdvanceUntilAsync(waiting, TimeSpan.FromSeconds(1), Ct);
            attempts.Should().Be(2);
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_pending_start_is_logged_once_per_reason_and_again_when_a_reason_changes_or_comes_back()
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var flag = new TestFlag();
        var interval = TimeSpan.FromMilliseconds(100);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger) { BypassFlag = new PolledFlag(flag.ReadAsync, interval, clock) };
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => throw new InvalidOperationException("no library"));
        router.Start();

        try
        {
            // The failed attempt is cleared by the flag, so a host that waits is told it is pending and not that a start failed.
            await clock.WaitForDelayAsync(TimeSpan.FromSeconds(1), Ct);
            await StepFlagAsync(core, flag, true, clock, interval);
            core.NoteStartPending();
            core.NoteStartPending();
            PendingLines(logger).Should().ContainSingle().Which.Should().Contain("bypass flag").And.NotContain("retry delay", "the same reason is said once, however many waiters note it");

            await StepFlagAsync(core, flag, false, clock, interval);
            core.NoteStartPending();
            PendingLines(logger).Should().HaveCount(2).And.Subject.Last().Should().Contain("retry delay").And.NotContain("has not returned", "no attempt runs while the loop sleeps");

            await StepFlagAsync(core, flag, true, clock, interval);
            await StepFlagAsync(core, flag, false, clock, interval);
            core.NoteStartPending();
            PendingLines(logger).Should().HaveCount(3).And.Subject.Last().Should().Contain("retry delay", "the same reason after the flag changed and changed back is a new event");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(10)]
    public async Task A_start_that_has_not_returned_in_its_bound_says_why_the_router_begins_in_bypass(int settingsSeconds)
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => new TaskCompletionSource<LibraryParts>().Task);

        // Settings that took the whole bound leave the start no time, so its attempt may not have run yet.
        var starting = Task.Run(() => core.Start(TimeSpan.FromSeconds(settingsSeconds)), Ct);

        try
        {
            await clock.AdvanceUntilAsync(starting, TimeSpan.FromSeconds(1), Ct);

            PendingLines(logger).Should().ContainSingle().Which.Should().Contain("start attempt has not returned");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_start_that_returns_or_fails_in_its_bound_says_nothing_of_a_pending_one(bool fails)
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => fails ? throw new InvalidOperationException("no library") : Task.FromResult(Parts(new FakeMigrationCache(), [])));

        try
        {
            router.Start();

            core.LibraryStarted.Should().Be(!fails);
            PendingLines(logger).Should().BeEmpty();
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_pending_start_names_the_attempt_while_the_parts_of_a_failed_attach_are_given_back()
    {
        var clock = new SignalingTimeProvider(Clock);
        var logger = new RecordingLogger();
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger);
        var hash = new RoutedHashCache<Item>(core, new RouterHashCacheRegistration<Item> { Name = "h", Group = "g", Source = new FakeHashBackend([], Clock), RedisKey = key => $"l:h:{key}" });
        var router = new Router(core, [("h", typeof(IHashCache<Item>), hash)]);
        var host = new BlockedStopHost();

        // No hash cache in the parts, so attaching fails and the started host is stopped, which does not return.
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache(), [host])));
        var starting = Task.Run(router.Start, Ct);

        try
        {
            await host.Stopping.WaitAsync(Ct);

            core.NoteStartPending();

            PendingLines(logger).Should().ContainSingle().Which.Should().Contain("has not returned").And.NotContain("retry delay");
        }
        finally
        {
            host.Release();
            await clock.AdvanceUntilAsync(starting, TimeSpan.FromSeconds(1), Ct);
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_start_signal_is_complete_for_a_router_with_no_library_to_start()
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);

        try
        {
            core.LibraryStarted.Should().BeTrue();
            router.WaitUntilStartedAsync(CancellationToken.None).IsCompletedSuccessfully.Should().BeTrue("a router with no library has none to wait for");
        }
        finally
        {
            await router.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_key_move_operations_wait_for_the_start_of_their_router()
    {
        var gate = new TaskCompletionSource<LibraryParts>();
        var node = await StartBoundedAsync(_ => gate.Task);
        var operations = new KeyMoveOperations(node.Router, null!);
        var waiting = operations.WaitUntilStartedAsync(Ct);
        var left = NextMode(node);

        waiting.IsCompleted.Should().BeFalse("the library has not started");
        gate.SetResult(Parts(new FakeMigrationCache()));
        await left.WaitAsync(Ct);

        await waiting.WaitAsync(Ct);
    }

    [Fact]
    public async Task A_late_start_after_the_bound_leaves_bypass_by_the_normal_order()
    {
        var gate = new TaskCompletionSource<LibraryParts>();
        var node = await StartBoundedAsync(_ => gate.Task);
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        var left = NextMode(node);

        gate.SetResult(Parts(new FakeMigrationCache()));

        (await left.WaitAsync(Ct)).Should().Be(RouterMode.Library);
    }

    [Fact]
    public async Task A_leave_whose_subscription_never_confirms_stays_in_bypass_reports_it_and_is_retried()
    {
        var node = NewNode(sourceTimeout: TimeSpan.FromSeconds(5));
        await node.Router.EnterBypassAsync(Ct);
        Bus.Subscribed = false;

        var leave = node.Router.LeaveBypassAsync(Ct);
        await node.Time.WaitForTimerWhileRunningAsync(TimeSpan.FromSeconds(5), leave, Ct);
        Clock.Advance(TimeSpan.FromSeconds(5));

        await Assert.ThrowsAsync<TimeoutException>(() => leave);
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        var left = NextMode(node);
        Bus.Subscribed = true;

        await node.Time.WaitForTimerAsync(TimeSpan.FromSeconds(5), Ct);
        Clock.Advance(TimeSpan.FromSeconds(5));

        (await left.WaitAsync(Ct)).Should().Be(RouterMode.Library, "the background retry left once the subscription was in place");
    }

    [Fact]
    public async Task A_leave_cancelled_after_the_mode_write_still_reopens_the_tier()
    {
        var node = NewNode();
        Store["k"] = new Item("stored");
        Store["held"] = new Item("held");
        await node.Router.EnterBypassAsync(Ct);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.SourceBackend.AfterRead = async () =>
        {
            started.TrySetResult();
            await release.Task;
        };
        var held = node.Cache.TryGetAsync("held", Ct).AsTask();
        await started.Task;
        node.SourceBackend.AfterRead = null;
        using var cancel = new CancellationTokenSource();
        var sourceReleasedAtNotification = false;
        node.Router.ModeChanged += (_, _) => sourceReleasedAtNotification = release.Task.IsCompleted;
        var leave = node.Router.LeaveBypassAsync(cancel.Token);
        await node.Time.WaitForTimerWhileRunningAsync(node.Core.SourceTimeout, leave, Ct);
        node.Router.Mode.Should().Be(RouterMode.Library);
        leave.IsCompleted.Should().BeFalse();

        try
        {
            await cancel.CancelAsync();
            leave.IsCompleted.Should().BeFalse("cancellation does not interrupt the committed transition");
        }
        finally
        {
            release.TrySetResult();
        }

        await held;
        await leave.WaitAsync(Ct);
        sourceReleasedAtNotification.Should().BeTrue();

        await node.Cache.TryGetAsync("k", Ct);
        node.IsLocal("k").Should().BeTrue("the committed transition finished and the tier serves again");
        node.Router.Mode.Should().Be(RouterMode.Library);
    }

    [Fact]
    public async Task A_handler_that_calls_back_into_the_router_does_not_deadlock_and_notifications_keep_their_order()
    {
        var node = NewNode();
        var seen = new List<RouterMode>();
        var left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Router.ModeChanged += (mode, _) =>
        {
            seen.Add(mode);
            if (mode == RouterMode.BypassLibrary)
            {
                node.Router.LeaveBypassAsync(Ct).GetAwaiter().GetResult();
            }
            else
            {
                left.TrySetResult();
            }
        };

        await node.Router.EnterBypassAsync(Ct).WaitAsync(Ct);

        await left.Task.WaitAsync(Ct);
        seen.Should().Equal(RouterMode.BypassLibrary, RouterMode.Library);
        node.Router.Mode.Should().Be(RouterMode.Library);
    }

    [Fact]
    public async Task A_source_write_in_bypass_returns_while_the_library_publish_hangs_and_the_peer_is_told_once_it_does_not()
    {
        var bypassed = NewNode(bypass: TestFlag.On);
        var peer = NewNode();
        Store["k"] = new Item("old");
        await peer.Cache.TryGetAsync("k", Ct);
        peer.IsLocal("k").Should().BeTrue();
        Bus.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await bypassed.Cache.SetAsync("k", new Item("new"), default, Ct).AsTask().WaitAsync(Ct);

        bypassed.SourceBackend.Writes.Should().Be(1);
        peer.IsLocal("k").Should().BeTrue("the announcement is stuck behind the hung publish");
        Bus.Hold.SetResult();
        Bus.Hold = null;
        await RunBackgroundAsync(bypassed, TimeSpan.FromMilliseconds(100));

        peer.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task Waiting_for_the_library_fails_at_once_with_the_error_of_a_start_that_failed()
    {
        var core = new RouterCore(new SignalingTimeProvider(Clock), TestSettings.Of(_ => true), NullLogger.Instance);
        var router = new Router(core, [("first", typeof(Item), new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = "first", Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key }))]);
        core.UseLibrary(_ => throw new InvalidOperationException("no library"));
        router.Start();

        var wait = WaitForLibraryAsync(router, Ct);

        wait.IsFaulted.Should().BeTrue("the retry of the start waits on a clock the test does not advance, so nothing else would end the wait");
        await wait.Awaiting(w => w).Should().ThrowAsync<InvalidOperationException>().WithMessage("no library");
    }

    [Fact]
    public async Task A_cache_that_cannot_attach_gives_back_what_the_earlier_ones_took_and_the_retry_attaches_all()
    {
        var hosted = new FakeHostedService();
        var clock = new SignalingTimeProvider(Clock);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        RoutedCache<Item> Make(string name) => new(core, new RouterCacheRegistration<Item> { Name = name, Group = "g", Source = new FakeBackend(Store, Clock), RedisKey = key => key });
        var router = new Router(core, [("first", typeof(Item), Make("first")), ("second", typeof(Item), Make("second"))]);
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache(), [hosted])));
        Bus.FailCreate = new InvalidOperationException("topic");
        Bus.FailCreateFor = "second";
        var left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        router.ModeChanged += (mode, _) =>
        {
            if (mode == RouterMode.Library)
            {
                left.TrySetResult();
            }
        };

        router.Start();

        router.Mode.Should().Be(RouterMode.BypassLibrary);
        Bus.Subscriptions.Should().Be(0, "the first cache's subscription was given back when the second failed");
        hosted.Stopped.Should().Be(1, "so were the stack's hosted services");
        Bus.FailCreate = null;
        await clock.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
        Clock.Advance(TimeSpan.FromSeconds(1));
        await left.Task.WaitAsync(Ct);

        Bus.Subscriptions.Should().Be(2);
        router.Mode.Should().Be(RouterMode.Library);
        await router.DisposeAsync();
    }

    [Fact]
    public async Task Dispose_with_a_leave_waiting_and_an_enter_queued_ends_both_and_throws_nothing_else()
    {
        var node = NewNode();
        await node.Router.EnterBypassAsync(Ct);
        Bus.Subscribed = false;
        var leave = node.Router.LeaveBypassAsync(Ct);
        await node.Time.WaitForTimerWhileRunningAsync(TimeSpan.FromMilliseconds(100), leave, Ct);
        leave.IsCompleted.Should().BeFalse();
        var enter = node.Router.EnterBypassAsync(Ct);
        enter.IsCompleted.Should().BeFalse();

        await node.StartDispose().WaitAsync(Ct);
        node.Core.TransitionsEnded.IsCompletedSuccessfully.Should().BeTrue();

        foreach (var transition in new[] { leave, enter })
        {
            var outcome = await Outcome(transition.WaitAsync(Ct));
            (outcome is null or OperationCanceledException or ObjectDisposedException).Should().BeTrue($"got {outcome}");
        }
    }

    [Fact]
    public async Task A_handler_that_blocks_on_disposing_the_router_completes()
    {
        var flag = new TestFlag();
        var node = NewNode(bypass: flag.ReadAsync);
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Router.ModeChanged += (_, _) =>
        {
            node.StartDispose().GetAwaiter().GetResult();
            disposed.TrySetResult();
        };
        flag.Value = true;

        await PollFlagAsync(node);

        await disposed.Task.WaitAsync(Ct);

        disposed.Task.IsCompletedSuccessfully.Should().BeTrue("the handler's own dispose returned");
        node.Core.IsStopped.Should().BeTrue();
    }

    [Fact]
    public async Task A_hosted_service_whose_stop_never_returns_does_not_hold_up_dispose()
    {
        var node = NewNode(lazyLibrary: () => Parts(new FakeMigrationCache(), [new HangingHostedService()]), cleanupBound: TimeSpan.FromMilliseconds(300));
        node.Router.Mode.Should().Be(RouterMode.Library);

        var dispose = node.StartDispose();
        var bound = TimeSpan.FromMilliseconds(300);
        await node.Time.WaitForTimerWhileRunningAsync(bound, dispose, Ct);
        await node.Time.WaitForTimerWhileRunningAsync(bound, dispose, Ct);
        Clock.Advance(bound);
        await dispose.WaitAsync(Ct);

        node.Core.UnfinishedCleanup.Should().Be(1, "the step is counted and left running");
    }

    [Fact]
    public async Task A_bypass_write_whose_publish_hangs_does_not_hold_up_teardown()
    {
        var node = NewNode(bypass: TestFlag.On);
        Bus.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await node.Cache.SetAsync("k", new Item("v"), default, Ct);
            var attempted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Bus.OnAttempt = () => attempted.TrySetResult();
            var delay = TimeSpan.FromMilliseconds(100);
            await node.Time.WaitForTimerAsync(delay, Ct);
            Clock.Advance(delay);
            await attempted.Task.WaitAsync(Ct);

            var teardown = node.DisposeAsync().AsTask();
            await teardown.WaitAsync(Ct);

            teardown.IsCompletedSuccessfully.Should().BeTrue();
            node.Core.IsIdle.Should().BeTrue("no background work is left behind the stuck publish");
            Bus.Published.Should().Be(0, "the publish never went out");
        }
        finally
        {
            Bus.Hold.TrySetResult();
        }
    }

    [Fact]
    public async Task The_start_waits_for_the_cutover_state_on_the_node_clock_and_gives_up_at_the_bound()
    {
        var startup = new SignalingTimeProvider(Clock);
        var store = new HangingCutoverStore();
        var bound = TimeSpan.FromMilliseconds(300);
        var wait = bound + TimeSpan.FromSeconds(1);
        var creating = Task.Run(() => NewNode(useLibrary: _ => false, bypass: TestFlag.On, lazyLibraryAsync: _ => new TaskCompletionSource<LibraryParts>().Task, startBound: bound, cutoverWhen: _ => true, cutoverStore: store, time: startup), Ct);

        try
        {
            await BoundedAsync(startup.WaitForTimerWhileRunningAsync(wait, creating, Ct), "the cutover state wait to arm its timer");
            creating.IsCompleted.Should().BeFalse();
            startup.Advance(wait);

            // The group has cut over, so the library start follows the state wait, and waits the start bound on the same clock.
            await BoundedAsync(startup.AdvanceUntilAsync(creating, bound, Ct), "the library start wait to end on the node clock");

            await BoundedAsync(creating, "the node to start");
        }
        finally
        {
            store.Release();
        }
    }

    [Fact]
    public async Task The_settings_and_the_library_share_one_start_bound()
    {
        var startup = new SignalingTimeProvider(Clock);
        var bound = TimeSpan.FromMilliseconds(300);
        using var release = new ManualResetEventSlim();
        var reads = 0;
        var creating = Task.Run(
            () => NewNode(
                useLibrary: _ =>
                {
                    if (Interlocked.Increment(ref reads) > TestSettings.GroupCount)
                    {
                        release.Wait(Ct);
                    }

                    return true;
                },
                lazyLibraryAsync: _ => new TaskCompletionSource<LibraryParts>().Task,
                startBound: bound,
                time: startup),
            Ct);
        try
        {
            await startup.WaitForTimerWhileRunningAsync(bound, creating, Ct);
            startup.Advance(bound);

            var node = await creating.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        }
        finally
        {
            release.Set();
        }
    }

    private static async Task ChangeFlagAsync(RouterCore core, TestFlag flag, bool value, SignalingTimeProvider clock, TimeSpan interval)
    {
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Seen() => changed.TrySetResult();
        core.BypassFlag!.Changed += Seen;
        try
        {
            flag.Value = value;
            await clock.AdvanceUntilAsync(changed.Task, interval, Ct);
        }
        finally
        {
            core.BypassFlag.Changed -= Seen;
        }
    }

    private static List<string> PendingLines(RecordingLogger logger) =>
        [.. logger.Entries.Where(e => e.Level == LogLevel.Warning && e.Message.Contains("has not started after the start wait bound")).Select(e => e.Message)];

    private static async Task StepFlagAsync(RouterCore core, TestFlag flag, bool value, SignalingTimeProvider clock, TimeSpan interval)
    {
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Seen() => changed.TrySetResult();
        core.BypassFlag!.Changed += Seen;
        try
        {
            flag.Value = value;
            clock.Advance(interval);
            await changed.Task.WaitAsync(Ct);
        }
        finally
        {
            core.BypassFlag.Changed -= Seen;
        }
    }

    private static async Task<Exception?> Outcome(Task task)
    {
        try
        {
            await task;
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private async Task<TestNode> StartBoundedAsync(Func<CancellationToken, Task<LibraryParts>> factory)
    {
        var startup = new SignalingTimeProvider(Clock);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bound = TimeSpan.FromMilliseconds(300);
        Task<LibraryParts> Start(CancellationToken token)
        {
            entered.TrySetResult();
            return factory(token);
        }

        var creating = Task.Run(() => NewNode(lazyLibraryAsync: Start, startBound: bound, time: startup), Ct);
        await entered.Task.WaitAsync(Ct);
        await startup.WaitForTimerWhileRunningAsync(bound, creating, Ct);
        creating.IsCompleted.Should().BeFalse();
        startup.Advance(bound);
        return await creating.WaitAsync(TimeSpan.FromSeconds(30), Ct);
    }

    private sealed class BlockedStopHost : Microsoft.Extensions.Hosting.IHostedService
    {
        private readonly TaskCompletionSource _stopping = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Stopping => _stopping.Task;

        public void Release() => _release.TrySetResult();

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _stopping.TrySetResult();
            return _release.Task;
        }
    }
}
