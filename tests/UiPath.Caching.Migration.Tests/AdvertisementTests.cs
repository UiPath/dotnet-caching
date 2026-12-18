using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class AdvertisementTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void An_entry_round_trips_with_its_tokens_and_escaped_text()
    {
        var written = new RouterAdvertisement("urn:host-p1;x=y", "3.2.0+abc", ["byp", "cut=g1", "rc=g1:7", "g1@4:ab12:S3f"], Left: true);

        RouterAdvertisement.TryParse(written.Encode(), out var read).Should().BeTrue();

        read!.Instance.Should().Be(written.Instance);
        read.Build.Should().Be(written.Build);
        read.Tokens.Should().Equal(written.Tokens);
        read.Left.Should().BeTrue();
        read.Has(RouterAdvertisement.Bypass).Should().BeTrue();
        written.Encode().Should().NotContain("vr=", "the format negotiation must not read a router entry as a node that reads values");
    }

    [Fact]
    public void Readers_skip_unknown_fields_and_tokens()
    {
        RouterAdvertisement.TryParse("kind=router;inst=n1;future=1;mig=zz9+byp++q=1:2;left=0", out var read).Should().BeTrue();

        read!.Has("byp").Should().BeTrue();
        read.Tokens.Should().Equal("zz9", "byp", "q=1:2");
        read.Left.Should().BeFalse();
        read.Build.Should().BeEmpty();
    }

    [Theory]
    [InlineData("urn:orders-abc")]
    [InlineData("urn:host+a;b=c%d?stack=x|y")]
    public void The_application_source_round_trips_through_its_token(string source)
    {
        var tokens = new List<string> { "byp" };
        new ApplicationTokens(source).AddTo(tokens);
        tokens.Add("cut=g1");
        var written = new RouterAdvertisement("urn:host-p1?stack=UiPath.Caching.Migration", "3.2.0", tokens);

        RouterAdvertisement.TryParse(written.Encode(), out var read).Should().BeTrue();

        read!.ApplicationSource.Should().Be(source);
        read.Tokens.Should().Equal(written.Tokens);
        read.Has("cut=g1").Should().BeTrue();
        read.Has(RouterAdvertisement.ApplicationSourcePrefix + "x").Should().BeFalse();
    }

    [Fact]
    public void An_entry_without_the_application_token_names_no_application_source_and_an_empty_source_adds_none()
    {
        var tokens = new List<string>();
        new ApplicationTokens(null).AddTo(tokens);
        new ApplicationTokens(" ").AddTo(tokens);

        tokens.Should().BeEmpty();
        new RouterAdvertisement("n1", "b", ["byp"]).ApplicationSource.Should().BeNull();
    }

    [Fact]
    public void The_application_source_is_the_source_uri_the_library_forms_its_node_id_from() =>
        ApplicationTokens.For(new Uri("urn:Orders-ABC")).Should().Be("urn:orders-abc");

    [Fact]
    public void The_setup_takes_the_application_source_from_the_root_options_else_from_the_routers_section()
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:SourceUri"] = "urn:Section-Host" }).Build().GetSection("Caching");
        var builder = new RouterBuilder().UseSourceConnection(() => throw new RedisException("not used"));

        var withRoot = new ServiceCollection().AddSingleton<IOptions<CacheOptions>>(Options.Create(new CacheOptions { SourceUri = new Uri("urn:App-Host") })).BuildServiceProvider();
        var withoutRoot = new ServiceCollection().BuildServiceProvider();

        AdvertisementSetup.TryCreate(withRoot, builder, "p1", section, NullLogger.Instance)!.ApplicationSource.Should().Be("urn:app-host");
        AdvertisementSetup.TryCreate(withoutRoot, builder, "p1", section, NullLogger.Instance)!.ApplicationSource.Should().Be("urn:section-host");
    }

    [Fact]
    public void On_a_source_connection_the_node_hash_carries_the_key_prefix_as_the_cutover_records_do()
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build().GetSection("Caching");
        var root = new ServiceCollection().AddSingleton<IOptions<RedisCacheOptions>>(Options.Create(new RedisCacheOptions { KeyPrefix = "svc:" })).BuildServiceProvider();
        var name = RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance }).ToString();

        // A source database prepends nothing, so the hash the stack's library nodes write through the prefixing connector is this name under the prefix.
        var onSource = AdvertisementSetup.TryCreate(root, new RouterBuilder().UseSourceConnection(() => throw new RedisException("not used")), "p1", section, NullLogger.Instance)!;
        var onConnector = AdvertisementSetup.TryCreate(root, new RouterBuilder(), "p1", section, NullLogger.Instance)!;

        onSource.Store.Key.ToString().Should().Be("svc:" + name);
        onSource.CutoverStore.Should().BeOfType<RedisCutoverStore>().Which.StateKey("g").ToString().Should().StartWith("svc:");
        onConnector.Store.Key.ToString().Should().Be(name);
    }

    [Fact]
    public async Task Without_an_instance_move_a_source_connection_carries_the_node_entry_and_the_cutover_records()
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build().GetSection("Caching");
        var source = InterceptingProxy.Wrap<IDatabase>(null!, (_, _) => null);
        var root = new ServiceCollection().AddSingleton<IOptions<RedisCacheOptions>>(Options.Create(new RedisCacheOptions { KeyPrefix = "svc:" })).BuildServiceProvider();
        var name = RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance }).ToString();

        var setup = AdvertisementSetup.TryCreate(root, new RouterBuilder().UseSourceConnection(() => source), "p1", section, NullLogger.Instance)!;

        setup.Store.Key.ToString().Should().Be("svc:" + name);
        (await setup.Store.DatabaseAsync(Ct)).Should().BeSameAs(source);
        setup.CutoverStore.Should().BeOfType<RedisCutoverStore>().Which.StateKey("g").ToString().Should().StartWith("svc:");
        setup.SourceStore.Should().BeNull();
    }

    [Theory]
    [InlineData("lib=3.2.0;inst=n1;vr=json")]
    [InlineData("kind=other;inst=n1;mig=byp")]
    [InlineData("kind=router;mig=byp")]
    [InlineData("")]
    public void Text_that_is_not_a_router_entry_does_not_parse(string text) =>
        RouterAdvertisement.TryParse(text, out _).Should().BeFalse();

    [Fact]
    public async Task Bypass_toggles_the_token()
    {
        await using var node = TestNode.Create(new FakeBus(), new ManualTimeProvider(DateTimeOffset.UnixEpoch), [], "c");
        var advertiser = Advertiser(() => throw new RedisException("down"), node.Core);
        advertiser.Current().Has(RouterAdvertisement.Bypass).Should().BeFalse();

        await node.Router.EnterBypassAsync(Ct);
        advertiser.Current().Has(RouterAdvertisement.Bypass).Should().BeTrue();

        await node.Router.LeaveBypassAsync(Ct);
        advertiser.Current().Has(RouterAdvertisement.Bypass).Should().BeFalse();
    }

    [Fact]
    public async Task Redis_down_never_throws_and_the_loop_keeps_retrying()
    {
        var attempts = 0;
        var clock = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var advertiser = Advertiser(
            () =>
            {
                Interlocked.Increment(ref attempts);
                throw new RedisException("down");
            },
            core,
            interval: TimeSpan.FromMilliseconds(20));

        (await advertiser.WriteAsync(Ct)).Should().BeFalse();
        advertiser.Start();
        var interval = TimeSpan.FromMilliseconds(20);
        // The loop's delay and not the timer of a write's cap, which every attempt creates for the same interval even when it fails at once.
        await clock.WaitForDelayAsync(interval, Ct);
        clock.Advance(interval);
        await clock.WaitForDelayAsync(interval, Ct);
        clock.Advance(interval);
        await clock.WaitForDelayAsync(interval, Ct);

        var stop = () => advertiser.StopAsync(TimeSpan.FromSeconds(1));
        await stop.Should().NotThrowAsync();
        Volatile.Read(ref attempts).Should().BeGreaterThanOrEqualTo(4, "the departing write is attempted too, and nothing threw");
    }

    [Fact]
    public async Task A_store_that_cannot_be_written_still_refreshes_the_mirror_and_fails_the_write()
    {
        var writes = 0;
        var logger = new RecordingLogger();
        var advertiser = AdvertiserWithMirror(
            new RouterAdvertisementStore(_ => throw new RedisException("destination down"), "caching:nodes"),
            new RouterAdvertisementStore(_ => ValueTask.FromResult(Recording(() => Interlocked.Increment(ref writes))), "caching:nodes"),
            logger);

        (await advertiser.WriteAsync(Ct)).Should().BeFalse("the store's failure still surfaces as a failed write");

        Volatile.Read(ref writes).Should().Be(1, "the mirror is on another instance and does not wait for the store");
        logger.Entries.Should().ContainSingle().Which.Level.Should().Be(LogLevel.Warning);
        logger.Entries[0].Message.Should().Contain("could not be written; retrying");
    }

    [Fact]
    public async Task A_mirror_that_cannot_be_written_does_not_fail_the_write_of_the_store()
    {
        var writes = 0;
        var logger = new RecordingLogger();
        var advertiser = AdvertiserWithMirror(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(Recording(() => Interlocked.Increment(ref writes))), "caching:nodes"),
            new RouterAdvertisementStore(_ => throw new RedisException("source down"), "caching:nodes"),
            logger);

        (await advertiser.WriteAsync(Ct)).Should().BeTrue();

        Volatile.Read(ref writes).Should().Be(1);
        logger.Entries.Should().ContainSingle().Which.Message.Should().Contain("on the mirror");
    }

    [Fact]
    public async Task A_store_that_hangs_is_given_up_after_one_interval_and_the_mirror_is_written_again()
    {
        var writes = 0;
        using var written = new SemaphoreSlim(0);
        var interval = TimeSpan.FromSeconds(15);
        var manual = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var clock = new SignalingTimeProvider(manual);
        var logger = new RecordingLogger();
        void OnWrite()
        {
            Interlocked.Increment(ref writes);
            written.Release();
        }

        var hang = new TaskCompletionSource<IDatabase>(TaskCreationOptions.RunContinuationsAsynchronously);
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => new ValueTask<IDatabase>(hang.Task), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            logger)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromResult(Recording(OnWrite)), "caching:nodes"),
        };

        for (var attempt = 1; attempt <= 3; attempt++)
        {
            var write = advertiser.WriteAsync(Ct);
            await written.WaitAsync(Ct);

            // The mirror's write has ended once only the store's cap is live, so the advance cannot end the mirror's write too.
            await manual.WaitForTimersAsync(() => manual.TimerCount == 1);
            await clock.AdvanceUntilAsync(write, interval, Ct);

            (await write).Should().BeFalse("a store that never answers fails the write instead of holding the loop");
            Volatile.Read(ref writes).Should().Be(attempt, "every attempt writes the mirror again");
        }

        logger.Entries.Should().HaveCount(3).And.OnlyContain(e => e.Level == LogLevel.Warning);
        logger.Entries[0].Message.Should().Contain("could not be written; retrying");
    }

    [Fact]
    public async Task A_mirror_whose_prune_hangs_does_not_stop_the_refreshes_of_the_store()
    {
        var writesAfterPrune = 0;
        var pruning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var interval = TimeSpan.FromSeconds(15);
        var clock = new SignalingTimeProvider(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        void OnStoreWrite()
        {
            if (pruning.Task.IsCompleted && Interlocked.Increment(ref writesAfterPrune) >= 3)
            {
                reached.TrySetResult();
            }
        }

        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(Pruneable(OnStoreWrite, hangRead: false)), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromResult(Pruneable(() => { }, hangRead: true, onRead: () => pruning.TrySetResult())), "caching:nodes"),
        };

        advertiser.Start();
        try
        {
            await clock.AdvanceUntilAsync(reached.Task, interval, Ct);
        }
        finally
        {
            await advertiser.StopAsync(TimeSpan.FromSeconds(1));
        }

        pruning.Task.IsCompleted.Should().BeTrue("the prune reached the mirror");
        Volatile.Read(ref writesAfterPrune).Should().BeGreaterThanOrEqualTo(3, "the store keeps receiving writes after the prune that hangs on the mirror");
    }

    [Fact]
    public async Task A_store_that_hangs_does_not_stretch_the_refreshes_of_the_mirror_past_one_interval()
    {
        var interval = TimeSpan.FromSeconds(15);
        var clock = new SignalingTimeProvider(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var mirrorWrites = 0;
        var backoffSeen = false;
        var hang = new TaskCompletionSource<IDatabase>(TaskCreationOptions.RunContinuationsAsynchronously);
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => new ValueTask<IDatabase>(hang.Task), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromResult(Recording(() => Interlocked.Increment(ref mirrorWrites))), "caching:nodes"),
        };

        advertiser.Start();
        try
        {
            while (Volatile.Read(ref mirrorWrites) < 3)
            {
                // The next live timer is a cap that the clock then ends, or a backoff, which the attempt that timed out must not be followed by.
                await clock.WaitForTimerAsync(
                    due =>
                    {
                        backoffSeen |= due < interval;
                        return true;
                    },
                    Ct);
                backoffSeen.Should().BeFalse("the attempt that timed out is the wait, a backoff does not come on top");
                clock.Advance(interval);
            }
        }
        finally
        {
            // The departing write hangs on the store too, and ends on the cap.
            await clock.AdvanceUntilAsync(advertiser.StopAsync(TimeSpan.FromSeconds(1)), interval, Ct);
        }
    }

    [Fact]
    public async Task A_mirror_that_hangs_does_not_stretch_the_refreshes_of_the_store_past_one_interval()
    {
        var interval = TimeSpan.FromSeconds(15);
        var manual = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var clock = new SignalingTimeProvider(manual);
        using var begun = new SemaphoreSlim(0);
        var held = new System.Collections.Concurrent.ConcurrentQueue<TaskCompletionSource<RedisResult>>();
        var open = false;
        var hang = new TaskCompletionSource<IDatabase>(TaskCreationOptions.RunContinuationsAsynchronously);

        // The store's write is held until the test lets it end, so that the clock never moves while it is in flight.
        var store = InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
        {
            if (method.Name != nameof(IDatabase.ScriptEvaluateAsync))
            {
                return null;
            }

            var write = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (Volatile.Read(ref open))
            {
                write.SetResult(RedisResult.Create(RedisValue.Null));
            }
            else
            {
                held.Enqueue(write);
                begun.Release();
            }

            return write.Task;
        });
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(store), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(_ => new ValueTask<IDatabase>(hang.Task), "caching:nodes"),
        };

        using var watching = new CancellationTokenSource();
        // The guard ends after the clock's wait bound with no timer asked for, so a write that never follows fails the test and does not hang it.
        var guard = clock.WaitForTimerAsync(_ => false, watching.Token);
        advertiser.Start();
        try
        {
            for (var attempt = 1; attempt <= 3; attempt++)
            {
                var next = begun.WaitAsync(Ct);
                (await Task.WhenAny(next, guard)).Should().BeSameAs(next, $"write {attempt} of the store follows the cap on the mirror's write at once, with no further interval");
                held.TryDequeue(out var write).Should().BeTrue();
                write!.SetResult(RedisResult.Create(RedisValue.Null));

                // The write ends on another thread, so one timer left of two means the store's cap is disposed and only the mirror's is live, the wait of this attempt.
                await manual.WaitForTimersAsync(() => manual.TimerCount == 1);
                clock.Advance(interval);
            }
        }
        finally
        {
            Volatile.Write(ref open, true);
            while (held.TryDequeue(out var write))
            {
                write.TrySetResult(RedisResult.Create(RedisValue.Null));
            }

            await watching.CancelAsync();
            await guard.WaitAsync(Ct).ContinueWith(_ => { }, TaskScheduler.Default);

            // The departing write hangs on the mirror too, and ends on the cap.
            await clock.AdvanceUntilAsync(advertiser.StopAsync(TimeSpan.FromSeconds(1)), interval, Ct);
        }
    }

    [Fact]
    public async Task A_slow_write_of_the_store_comes_off_the_next_wait_so_the_mirror_is_refreshed_once_per_interval()
    {
        var interval = TimeSpan.FromSeconds(15);
        var slow = TimeSpan.FromSeconds(10);
        var manual = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var clock = new SignalingTimeProvider(manual);
        var mirrorWrites = 0;
        using var held = new HeldWrites(null, null);
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(held.Database), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromResult(Recording(() => Interlocked.Increment(ref mirrorWrites))), "caching:nodes"),
        };

        advertiser.Start();
        try
        {
            // The mirror answers at once and the store's write is held: one timer left of two means only the store's cap is live.
            (await held.Begun.WaitAsync(TimeSpan.FromSeconds(30), Ct)).Should().BeTrue("the first write reaches the store");
            await manual.WaitForTimersAsync(() => manual.TimerCount == 1);
            Volatile.Read(ref mirrorWrites).Should().Be(1);

            // The store answers after 10 s, short of its cap, so no cap ends the write.
            clock.Advance(slow);
            held.Complete();

            // The next wait is what is left of the interval, so the mirror's entry is 15 s old at its next write, and not 25 s.
            await clock.WaitForDelayAsync(interval - slow, Ct);
            clock.Advance(interval - slow);
            (await held.Begun.WaitAsync(TimeSpan.FromSeconds(30), Ct)).Should().BeTrue("the second write follows what is left of the interval");
            await manual.WaitForTimersAsync(() => manual.TimerCount == 1);
            Volatile.Read(ref mirrorWrites).Should().Be(2);
        }
        finally
        {
            held.Open = true;
            held.Complete();
            await advertiser.StopAsync(TimeSpan.FromSeconds(1));
        }
    }

    [Fact]
    public async Task Without_a_mirror_the_write_and_the_prune_of_the_store_have_no_cap_of_one_interval()
    {
        var interval = TimeSpan.FromSeconds(15);
        var manual = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var clock = new SignalingTimeProvider(manual);
        var readBegun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var held = new HeldWrites(readBegun, readGate.Task);
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(held.Database), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance);

        // The write answers later than one interval on the clock, and no cap timer ends it.
        var write = advertiser.WriteAsync(Ct);
        await held.Begun.WaitAsync(Ct);
        manual.TimersCreated.Should().Be(0, "no cap is created without a mirror");
        clock.Advance(interval * 2);
        write.IsCompleted.Should().BeFalse();
        held.Complete();
        (await write.WaitAsync(Ct)).Should().BeTrue("a write that answers after more than one interval still succeeds");

        // The 10th write of the loop is followed by a prune, whose read is held past one interval too.
        held.Open = true;
        advertiser.Start();
        try
        {
            await clock.AdvanceEachTimerUntilAsync(interval, readBegun.Task, Ct);
            var created = manual.TimersCreated;
            clock.Advance(interval * 2);
            manual.TimersCreated.Should().Be(created, "the prune creates no cap timer");
            readGate.SetResult();
            await clock.WaitForDelayAsync(interval, Ct);
        }
        finally
        {
            readGate.TrySetResult();
            await advertiser.StopAsync(TimeSpan.FromSeconds(1));
        }
    }

    [Fact]
    public async Task A_mirror_that_hangs_holds_the_store_for_one_interval_across_the_prune_too()
    {
        var interval = TimeSpan.FromSeconds(15);
        var manual = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var clock = new SignalingTimeProvider(manual);
        var mirrorReads = 0;
        using var held = new HeldWrites(null, null);
        var mirror = InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
        {
            switch (method.Name)
            {
                case nameof(IDatabase.ScriptEvaluateAsync):
                    return new TaskCompletionSource<RedisResult>().Task;
                case nameof(IDatabase.ExecuteAsync):
                    Interlocked.Increment(ref mirrorReads);
                    return new TaskCompletionSource<RedisResult>().Task;
                default:
                    return null;
            }
        });
        var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(held.Database), "caching:nodes"),
            "urn:test",
            "test-build",
            [],
            interval,
            TimeSpan.FromSeconds(120),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromResult(mirror), "caching:nodes"),
        };

        using var watching = new CancellationTokenSource();
        // The guard ends after the clock's wait bound with no timer asked for, so a write that never follows fails the test and does not hang it.
        var guard = clock.WaitForTimerAsync(_ => false, watching.Token);
        advertiser.Start();
        try
        {
            // Every write ends on the cap of the mirror; the 10th is followed by the prune.
            for (var attempt = 1; attempt <= 10; attempt++)
            {
                var next = held.Begun.WaitAsync(Ct);
                (await Task.WhenAny(next, guard)).Should().BeSameAs(next, $"write {attempt} of the store follows the previous one at once");
                held.Complete();
                await manual.WaitForTimersAsync(() => manual.TimerCount == 1);
                clock.Advance(interval);
            }

            var eleventh = held.Begun.WaitAsync(Ct);
            (await Task.WhenAny(eleventh, guard)).Should().BeSameAs(eleventh, "the prune adds no interval to the cap that ended the write");
            Volatile.Read(ref mirrorReads).Should().Be(0, "the prune skips a mirror that the cap ended the write of");
        }
        finally
        {
            held.Open = true;
            held.Complete();
            await watching.CancelAsync();
            await guard.WaitAsync(Ct).ContinueWith(_ => { }, TaskScheduler.Default);

            // The departing write hangs on the mirror too, and ends on the cap.
            await clock.AdvanceUntilAsync(advertiser.StopAsync(TimeSpan.FromSeconds(1)), interval, Ct);
        }
    }

    [Fact]
    public async Task A_stalled_connection_never_holds_the_stop()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var advertiser = Advertiser(
            () =>
            {
                entered.TrySetResult();
                release.Wait(Ct);
                throw new RedisException("released");
            },
            core);
        advertiser.Start();
        try
        {
            await entered.Task.WaitAsync(Ct);
            var bound = TimeSpan.FromMilliseconds(200);
            var stopping = advertiser.StopAsync(bound);
            clock.Advance(bound);
            await stopping.WaitAsync(Ct);
            release.IsSet.Should().BeFalse("the stop ended on its bound while the write was still stalled");
        }
        finally
        {
            release.Set();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposing_twice_releases_the_stop_source_only_after_the_running_loop_exits(bool stopFirst)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var ct = Ct;
        var tokens = new BlockingAdvertisementTokens(() =>
        {
            entered.TrySetResult();
            release.Wait(ct);
        });
        var store = new RouterAdvertisementStore(_ => throw new RedisException("down"), "caching:nodes");
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var advertiser = new RouterAdvertiser(
            store, "urn:test", "b", [tokens], TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(120), clock, NullLogger.Instance);
        var source = (CancellationTokenSource)typeof(RouterAdvertiser)
            .GetField("_stop", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(advertiser)!;
        Action readToken = () => _ = source.Token;
        advertiser.Start();
        try
        {
            await entered.Task.WaitAsync(ct);
            if (stopFirst)
            {
                var stopping = advertiser.StopAsync(TimeSpan.Zero);
                clock.Advance(TimeSpan.Zero);
                await stopping.WaitAsync(ct);
            }

            advertiser.Dispose();
            advertiser.Dispose();
            await advertiser.StopAsync(TimeSpan.Zero);

            source.IsCancellationRequested.Should().BeTrue();
            readToken.Should().NotThrow("the advertisement loop is still running");
        }
        finally
        {
            release.Set();
        }

        await advertiser.Shutdown.WaitAsync(ct);
        readToken.Should().Throw<ObjectDisposedException>();
        advertiser.Dispose();
        await advertiser.StopAsync(TimeSpan.Zero);
    }

    [Fact]
    public async Task An_abandoned_acquisition_is_reused_not_doubled_and_its_fault_is_observed()
    {
        var unobserved = new List<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args) => unobserved.AddRange(args.Exception.InnerExceptions);
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        using var release = new ManualResetEventSlim();
        var calls = 0;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var bound = TimeSpan.FromMilliseconds(100);
        var store = new RouterAdvertisementStore(
            _ =>
            {
                Interlocked.Increment(ref calls);
                entered.TrySetResult();
                release.Wait(Ct);
                throw new RedisException("released");
            },
            "caching:nodes");
        var entry = new RouterAdvertisement("n", "b", []);

        try
        {
            using var first = new CancellationTokenSource(bound, clock);
            var abandon = store.WriteAsync("f", entry, first.Token);
            await entered.Task.WaitAsync(Ct);
            clock.Advance(bound);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandon);

            using var second = new CancellationTokenSource(bound, clock);
            var again = store.WriteAsync("f", entry, second.Token);
            clock.Advance(bound);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => again);

            Volatile.Read(ref calls).Should().Be(1, "the running acquisition is reused while it is still running");
        }
        finally
        {
            release.Set();
        }

        var after = () => store.WriteAsync("f", entry, Ct);
        await after.Should().ThrowAsync<RedisException>();
        Volatile.Read(ref calls).Should().BeLessThanOrEqualTo(2);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        TaskScheduler.UnobservedTaskException -= OnUnobserved;
        unobserved.Should().NotContain(ex => ex.Message == "released", "the abandoned acquisition's fault is observed");
    }

    [Fact]
    public async Task Mode_change_nudges_keep_the_failure_backoff()
    {
        var attempts = 0;
        var clock = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        var core = new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var advertiser = Advertiser(
            () =>
            {
                Interlocked.Increment(ref attempts);
                throw new RedisException("down");
            },
            core,
            interval: TimeSpan.FromHours(1),
            clock: clock);
        advertiser.Start();
        await clock.WaitForTimerAsync(TimeSpan.FromMilliseconds(500), Ct);

        for (var i = 0; i < 30; i++)
        {
            advertiser.Nudge();
        }

        clock.Advance(TimeSpan.FromMilliseconds(499));
        await Task.Yield();
        Volatile.Read(ref attempts).Should().Be(1, "the first retry waits its 500 ms backoff whatever the nudges");
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await clock.WaitForTimerAsync(TimeSpan.FromSeconds(1), Ct);
        Volatile.Read(ref attempts).Should().Be(2);
        await advertiser.StopAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task A_loop_that_faults_is_logged_and_the_stop_never_throws()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var logger = new ErrorSignal();
        var core = new RouterCore(clock, TestSettings.Of(_ => true), logger);
        var store = new RouterAdvertisementStore(_ => throw new RedisException("down"), "caching:nodes");
        var advertiser = new RouterAdvertiser(store, "urn:test", "b", [new BypassTokens(core)], TimeSpan.FromMilliseconds(-5), TimeSpan.FromSeconds(120), clock, logger);
        advertiser.Start();
        await logger.Logged.Task.WaitAsync(Ct);

        var stop = () => advertiser.StopAsync(TimeSpan.FromSeconds(1));

        await stop.Should().NotThrowAsync();
        advertiser.Stopped.Should().BeTrue();
        await stop.Should().NotThrowAsync("a second stop does nothing");
    }

    [Theory]
    [InlineData(1, 500)]
    [InlineData(2, 1000)]
    [InlineData(5, 8000)]
    [InlineData(6, 15000)]
    [InlineData(40, 15000)]
    public void Backoff_doubles_up_to_the_interval(int failures, int expectedMilliseconds) =>
        RouterAdvertiser.Backoff(failures, TimeSpan.FromSeconds(15)).Should().Be(TimeSpan.FromMilliseconds(expectedMilliseconds));

    [Fact]
    public void Entries_count_for_the_liveness_window_plus_two_intervals_and_are_pruned_later()
    {
        var advertiser = Advertiser(() => null!, new RouterCore(new ManualTimeProvider(DateTimeOffset.UnixEpoch), TestSettings.Of(_ => true), NullLogger.Instance), interval: TimeSpan.FromSeconds(15));
        advertiser.Fresh.Should().Be(TimeSpan.FromSeconds(150));
        advertiser.Gone.Should().Be(TimeSpan.FromSeconds(300));
        advertiser.Field.Should().Be("urn:test" + RouterAdvertisement.FieldSuffix);
    }

    [Theory]
    [InlineData("urn:host", "urn:host-pabc?stack=UiPath.Caching.Migration")]
    [InlineData("urn:host?x=1", "urn:host-pabc?stack=UiPath.Caching.Migration")]
    public void The_identity_is_the_stack_form_then_the_process_part(string source, string expected) =>
        RouterServiceCollectionExtensions.StackIdentity(new Uri(source), "abc").ToString().Should().Be(expected);

    internal static RouterAdvertiser Advertiser(Func<IDatabase> database, RouterCore core, TimeSpan? interval = null, TimeSpan? liveness = null, TimeProvider? clock = null) =>
        new(
            new RouterAdvertisementStore(_ => ValueTask.FromResult(database()), "caching:nodes"),
            "urn:test",
            "test-build",
            [new BypassTokens(core)],
            interval ?? TimeSpan.FromSeconds(15),
            liveness ?? TimeSpan.FromSeconds(120),
            clock ?? core.Clock,
            NullLogger.Instance);

    private static RouterAdvertiser AdvertiserWithMirror(RouterAdvertisementStore store, RouterAdvertisementStore mirror, ILogger logger) =>
        new(store, "urn:test", "test-build", [], TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(120), new ManualTimeProvider(DateTimeOffset.UnixEpoch), logger)
        {
            Mirror = mirror,
        };

    // A database that answers the entry's write script and counts it.
    private static IDatabase Recording(Action onWrite) => InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
    {
        if (method.Name != nameof(IDatabase.ScriptEvaluateAsync))
        {
            return null;
        }

        onWrite();
        return Task.FromResult(RedisResult.Create(RedisValue.Null));
    });

    // A database that answers the entry's write script and the prune's read of an empty hash, or never answers the read.
    private static IDatabase Pruneable(Action onWrite, bool hangRead, Action? onRead = null) => InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
    {
        switch (method.Name)
        {
            case nameof(IDatabase.ScriptEvaluateAsync):
                onWrite();
                return Task.FromResult(RedisResult.Create(RedisValue.Null));
            case nameof(IDatabase.ExecuteAsync):
                onRead?.Invoke();
                return hangRead
                    ? new TaskCompletionSource<RedisResult>().Task
                    : Task.FromResult(RedisResult.Create([RedisResult.Create((RedisValue)"1"), RedisResult.Create((RedisValue)"0")]));
            case nameof(IDatabase.HashGetAllAsync):
                return Task.FromResult(Array.Empty<HashEntry>());
            default:
                return null;
        }
    });

    // A store whose write is held until the test completes it, or answers at once once opened; the prune's read answers an empty hash, after the gate when there is one.
    private sealed class HeldWrites : IDisposable
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<TaskCompletionSource<RedisResult>> _held = new();
        private volatile bool _open;

        public HeldWrites(TaskCompletionSource? readBegun, Task? readGate)
        {
            Database = InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
            {
                switch (method.Name)
                {
                    case nameof(IDatabase.ScriptEvaluateAsync):
                        var write = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
                        if (_open)
                        {
                            write.SetResult(RedisResult.Create(RedisValue.Null));
                        }
                        else
                        {
                            _held.Enqueue(write);
                            Begun.Release();
                        }

                        return write.Task;
                    case nameof(IDatabase.ExecuteAsync):
                        readBegun?.TrySetResult();
                        return readGate is null
                            ? Task.FromResult(Time())
                            : readGate.ContinueWith(_ => Time(), TaskScheduler.Default);
                    case nameof(IDatabase.HashGetAllAsync):
                        return Task.FromResult(Array.Empty<HashEntry>());
                    default:
                        return null;
                }
            });
        }

        public IDatabase Database { get; }

        public SemaphoreSlim Begun { get; } = new(0);

        public bool Open
        {
            set => _open = value;
        }

        // Ends the writes held so far.
        public void Complete()
        {
            while (_held.TryDequeue(out var write))
            {
                write.TrySetResult(RedisResult.Create(RedisValue.Null));
            }
        }

        public void Dispose() => Begun.Dispose();

        private static RedisResult Time() => RedisResult.Create([RedisResult.Create((RedisValue)"1"), RedisResult.Create((RedisValue)"0")]);
    }

    private sealed class ErrorSignal : ILogger
    {
        public TaskCompletionSource Logged { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Error;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
            {
                Logged.TrySetResult();
            }
        }
    }

    private sealed class BlockingAdvertisementTokens(Action wait) : IAdvertisementTokens
    {
        public void AddTo(List<string> tokens) => wait();
    }
}
