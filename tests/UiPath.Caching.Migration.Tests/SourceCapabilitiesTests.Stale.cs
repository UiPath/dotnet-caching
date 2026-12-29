namespace UiPath.Caching.Migration.Tests;

public sealed partial class SourceCapabilitiesTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_opted_in_point_and_batch_reads_serve_a_physically_live_stale_value(bool allowReads)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads));
        var cache = node.Router.Get<Item>(CacheName);
        var item = new Item("old");
        var fresh = Clock.GetUtcNow();
        var physical = fresh.AddSeconds(3);
        source.Put("key", item, new(fresh, physical));

        var expected = allowReads ? item : null;
        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(expected);
        (await cache.GetAsync(["key"], Ct)).Should().ContainSingle().Which.Value.Should().Be(expected);
        node.IsLocal("key").Should().BeFalse();
        source.PointWrites.Should().Be(0);
        Clock.Advance(TimeSpan.FromSeconds(3));

        (await node.Cache.TryGetAsync("key", Ct)).Should().BeNull();
        (await cache.GetAsync(["key"], Ct)).Should().ContainSingle().Which.Value.Should().BeNull();
        source.Rows["foreign/key"].Validity!.PhysicalUntil.Should().Be(physical);
    }

    [Theory]
    [InlineData("serve")]
    [InlineData("invalidated")]
    [InlineData("expired")]
    [InlineData("cancelled")]
    public async Task Factory_fallback_checks_policy_invalidation_expiry_and_caller_cancellation(string outcome)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: false));
        var item = new Item("old");
        var fresh = Clock.GetUtcNow().AddSeconds(-1);
        source.Put("key", item, new(fresh, fresh.AddSeconds(4)));
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task<Item?> Generate(CancellationToken token)
        {
            switch (outcome)
            {
                case "invalidated":
                    node.Cache.EvictLocal("key");
                    break;
                case "expired":
                    Clock.Advance(TimeSpan.FromSeconds(3));
                    break;
                case "cancelled":
                    cancel.Cancel();
                    token.ThrowIfCancellationRequested();
                    break;
            }

            return Task.FromException<Item?>(new InvalidOperationException("factory"));
        }

        var call = node.Cache.GetOrAddAsync("key", Generate, cancellationToken: cancel.Token).AsTask();
        if (outcome == "serve")
        {
            (await call).Should().Be(item);
        }
        else if (outcome == "cancelled")
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
        }
        else
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => call);
        }

        source.PointWrites.Should().Be(0);
        node.IsLocal("key").Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Factory_fallback_confirms_the_current_primary_value(bool removed)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: false));
        var now = Clock.GetUtcNow();
        var replacement = new Item("replacement");
        source.Put("key", new Item("old"), new(now, now.AddMinutes(1)));

        var result = node.Cache.GetOrAddAsync(
            "key",
            token =>
            {
                token.ThrowIfCancellationRequested();
                if (removed)
                {
                    source.Rows.TryRemove("foreign/key", out _);
                }
                else
                {
                    source.Put("key", replacement);
                }

                return Task.FromException<Item?>(new InvalidOperationException("factory"));
            },
            cancellationToken: Ct).AsTask();
        if (removed)
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => result);
        }
        else
        {
            (await result).Should().Be(replacement);
        }

        source.PointReads.Should().Be(2);
    }

    [Fact]
    public async Task A_soft_timeout_serves_the_confirmed_copy_and_stores_the_late_factory_result()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var policy = new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        };
        var node = await OpenAsync(source, sourcePolicy: policy);
        var now = Clock.GetUtcNow();
        var stale = new Item("old");
        var replacement = new Item("fresh");
        source.Put("key", stale, new(now, now.AddMinutes(1)));
        var generator = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Bus.OnPublish = _ => published.TrySetResult();

        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var read = node.Cache.GetOrAddAsync("key", token => generator.Task.WaitAsync(token), cancellationToken: caller.Token).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, read, Ct);
        Clock.Advance(timeout);
        (await read).Should().Be(stale);
        node.IsLocal("key").Should().BeFalse();
        source.Rows["foreign/key"].Validity!.FreshUntil.Should().Be(now);

        caller.Cancel();
        generator.SetResult(replacement);
        await published.Task.WaitAsync(Ct);
        source.Rows["foreign/key"].Read.Value.Should().Be(replacement);
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task A_factory_value_that_asks_for_less_than_both_tiers_replaces_no_stale_copy(GeneratedStorage storage, int runs)
    {
        var source = new InPlaceSource();
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };
        var node = await OpenAsync(source, sourcePolicy: policy, localCap: TimeSpan.FromMinutes(1));
        var now = Clock.GetUtcNow();
        var stale = new Item("old");
        source.Put("key", stale, new(now, now.AddMinutes(1)));
        var calls = 0;
        Task<GeneratedValue<Item>> Generate(CancellationToken token)
        {
            calls++;
            return Task.FromResult(new GeneratedValue<Item>(new Item("fresh"), now.AddMinutes(5)) { Storage = storage });
        }

        (await ((ICache<Item>)node.Cache).GetOrAddWithExpirationAsync("key", Generate, Ct)).Should().Be(new Item("fresh"));
        (await ((ICache<Item>)node.Cache).GetOrAddWithExpirationAsync("key", Generate, Ct)).Should().Be(new Item("fresh"));

        calls.Should().Be(runs, "a memory-only value is kept in the router's local tier, and one with no storage nowhere");
        source.Rows["foreign/key"].Read.Value.Should().Be(stale, "neither instance is written");
    }

    [Fact]
    public async Task A_joining_caller_reloads_when_the_shared_stale_copy_expires_before_consumption()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: false));
        var physical = Clock.GetUtcNow().AddSeconds(3);
        source.Put("key", new Item("old"), new(Clock.GetUtcNow(), physical));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var leader = node.Cache.GetOrAddAsync(
            "key",
            _ =>
            {
                entered.SetResult();
                return failure.Task;
            },
            cancellationToken: Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        var fresh = new Item("joined factory");
        var joined = node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(fresh), cancellationToken: Ct).AsTask();

        // Interpret the confirmed snapshot, then expire it as the leader samples its last serving check.
        source.AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.Advance(TimeSpan.FromSeconds(3))));
        failure.SetException(new InvalidOperationException("factory"));
        (await joined).Should().Be(fresh);
        await ((Task)leader).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
    }

    [Fact]
    public async Task A_joining_caller_loads_again_when_the_late_factory_it_was_handed_ends_cancelled()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var life = TimeSpan.FromSeconds(10);
        var node = await OpenAsync(source, sourcePolicy: new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        });
        var now = Clock.GetUtcNow();
        var stale = new Item("old");
        source.Put("key", stale, new(now, now + life));
        var generated = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expiryReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var leader = node.Cache.GetOrAddAsync("key", _ => generated.Task, cancellationToken: Ct).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, leader, Ct);
        var fresh = new Item("joined factory");
        var joined = node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(fresh), cancellationToken: Ct).AsTask();

        // The copy expires once the leader has accepted it, so the joining caller cannot be served it and waits for the late factory.
        source.AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.AfterNextRead(() =>
        {
            Clock.Advance(life - timeout);
            expiryReached.TrySetResult();
        })));
        Clock.Advance(timeout);
        (await leader).Should().Be(stale);
        await expiryReached.Task.WaitAsync(Ct);
        generated.SetException(new OperationCanceledException(new CancellationToken(canceled: true)));

        (await joined).Should().Be(fresh);
    }

    [Fact]
    public async Task A_timeout_of_the_late_factory_reaches_the_joining_caller_although_the_leaders_token_has_ended()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var life = TimeSpan.FromSeconds(10);
        var node = await OpenAsync(source, sourcePolicy: new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        });
        var now = Clock.GetUtcNow();
        var stale = new Item("old");
        source.Put("key", stale, new(now, now + life));
        var generated = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expiryReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();
        var leader = node.Cache.GetOrAddAsync("key", _ => generated.Task, cancellationToken: leaving.Token).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, leader, Ct);
        var runs = 0;
        var joined = node.Cache.GetOrAddAsync(
            "key",
            _ =>
            {
                runs++;
                return Task.FromResult<Item?>(new Item("joined factory"));
            },
            cancellationToken: Ct).AsTask();
        source.AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.AfterNextRead(() =>
        {
            Clock.Advance(life - timeout);
            expiryReached.TrySetResult();
        })));
        Clock.Advance(timeout);
        (await leader).Should().Be(stale);
        await expiryReached.Task.WaitAsync(Ct);
        await leaving.CancelAsync();
        var failure = new TaskCanceledException("timed out", new TimeoutException());
        generated.SetException(failure);

        (await Record.ExceptionAsync(() => joined)).Should().BeSameAs(failure);
        runs.Should().Be(0);
    }

    [Fact]
    public async Task A_soft_timeout_with_no_servable_copy_keeps_awaiting_the_factory()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var node = await OpenAsync(source, sourcePolicy: new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        });
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("old"), new(now, now.AddSeconds(3)));
        var generated = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var confirmed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var load = node.Cache.GetOrAddAsync("key", _ => generated.Task, cancellationToken: Ct).AsTask();

        await node.Time.WaitForTimerWhileRunningAsync(timeout, load, Ct);
        source.AfterPointRead = () => confirmed.TrySetResult();
        Clock.Advance(timeout);
        await confirmed.Task.WaitAsync(Ct);
        var fresh = new Item("completed factory");
        generated.SetResult(fresh);

        (await load).Should().Be(fresh);
        source.Rows["foreign/key"].Read.Value.Should().Be(fresh);
    }

    [Fact]
    public async Task A_soft_fallback_that_expires_after_confirmation_awaits_the_original_factory()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var life = TimeSpan.FromSeconds(10);
        var node = await OpenAsync(source, sourcePolicy: new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        });
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("old"), new(now, now + life));
        var generated = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expiryReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var load = node.Cache.GetOrAddAsync(
            "key",
            token =>
            {
                Interlocked.Increment(ref calls).Should().Be(1);
                return generated.Task.WaitAsync(token);
            },
            cancellationToken: Ct).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, load, Ct);
        source.AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() =>
        {
            Clock.Advance(life - timeout);
            expiryReached.TrySetResult();
        }));
        Clock.Advance(timeout);
        await expiryReached.Task.WaitAsync(Ct);

        var fresh = new Item("original factory");
        generated.SetResult(fresh);

        (await load).Should().Be(fresh);
        source.Rows["foreign/key"].Read.Value.Should().Be(fresh);
    }

    [Fact]
    public async Task A_follower_with_an_expired_fallback_awaits_the_handed_off_factory()
    {
        var source = new InPlaceSource();
        var timeout = TimeSpan.FromSeconds(7);
        var life = TimeSpan.FromSeconds(10);
        var node = await OpenAsync(source, sourcePolicy: new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeTimeout = timeout,
        });
        var now = Clock.GetUtcNow();
        var stale = new Item("old");
        source.Put("key", stale, new(now, now + life));
        var generated = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var leader = node.Cache.GetOrAddAsync("key", token => generated.Task.WaitAsync(token), cancellationToken: Ct).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, leader, Ct);
        var follower = node.Cache.GetOrAddAsync("key", _ => throw new InvalidOperationException("the leader's factory is still running"), cancellationToken: Ct).AsTask();
        source.AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.Advance(life - timeout))));
        Clock.Advance(timeout);
        (await leader).Should().Be(stale);

        var fresh = new Item("leader factory");
        generated.SetResult(fresh);

        (await follower).Should().Be(fresh);
        source.Rows["foreign/key"].Read.Value.Should().Be(fresh);
    }

    [Fact]
    public async Task A_failed_factory_rereads_a_fresh_winner_when_its_guard_changed()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: true));
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("old"), new(now, now.AddMinutes(1)));
        var winner = new Item("peer");

        var result = await node.Cache.GetOrAddAsync(
            "key",
            async token =>
            {
                (await node.Cache.SetAsync("key", winner, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                throw new InvalidOperationException("failed factory");
            },
            cancellationToken: Ct);

        result.Should().Be(winner);
    }

    [Fact]
    public async Task A_clear_invalidates_a_stale_factory_candidate()
    {
        var source = new ClearableSource { ClearEnabled = true };
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: true));
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("old"), new(now, now.AddMinutes(1)));

        var read = node.Cache.GetOrAddAsync(
            "key",
            async token =>
            {
                await node.Cache.ClearAsync(token);
                throw new InvalidOperationException("factory");
            },
            cancellationToken: Ct).AsTask();

        await Assert.ThrowsAsync<InvalidOperationException>(() => read);
    }

    [Fact]
    public async Task Point_stale_serving_checks_cancellation_and_records_a_served_value()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: true));
        using var meter = new MeterCollector(CacheName);
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("old"), new(now, now.AddMinutes(1)));

        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(new Item("old"));
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        source.AfterPointRead = caller.Cancel;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => node.Cache.TryGetAsync("key", caller.Token).AsTask());
        meter.Count(RouterTelemetry.RouterStaleServed).Should().Be(1);
    }

    [Fact]
    public async Task A_failed_batch_factory_returns_only_eligible_source_candidates()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, sourcePolicy: StalePolicy(allowReads: false));
        var now = Clock.GetUtcNow();
        var stale = new Item("retained");
        source.Put("stale", stale, new(now.AddSeconds(-1), now.AddSeconds(3)));
        var cache = node.Router.Get<Item>(CacheName);
        KeyValuePair<CacheKey, int>[] entries = [new("stale", 1)];
        static Task<KeyValuePair<int, Item?>[]> Generate(int[] states, CancellationToken token) =>
            Task.FromException<KeyValuePair<int, Item?>[]>(new InvalidOperationException("factory"));

        (await cache.GetOrAddAsync(entries, Generate, Ct)).Should().ContainSingle().Which.Value.Should().Be(stale);
        node.IsLocal("stale").Should().BeFalse();
        source.PointWrites.Should().Be(0);
        Clock.Advance(TimeSpan.FromSeconds(3));
        await Assert.ThrowsAsync<InvalidOperationException>(() => cache.GetOrAddAsync(entries, Generate, Ct).AsTask());
    }

    // On a library route without a batch of its own, a failed generator fails the batch, whatever copy a read saw. A made value still replaces that copy.
    [Fact]
    public async Task A_routed_batch_serves_no_stale_copy_and_names_it_to_the_store()
    {
        var node = Own(TestNode.Create(Bus, Clock, Store, CacheName, sourceAdapter: new InPlaceSource { Clock = Clock }, sourcePolicy: StalePolicy(allowReads: true)));
        var stale = new SourceStaleCandidate<Item>(new Item("old"), Clock.GetUtcNow().AddSeconds(-1), Clock.GetUtcNow().AddMinutes(1));
        node.LibraryBackend.StaleRead = stale;
        ICache<Item> cache = node.Cache;
        KeyValuePair<CacheKey, int>[] entries = [new("k", 1)];

        await Assert.ThrowsAsync<InvalidOperationException>(() => cache.GetOrAddAsync(entries, static (_, _) => throw new InvalidOperationException("generator"), Ct).AsTask());
        var loaded = await cache.GetOrAddAsync(entries, static (_, _) => Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, new Item("made"))]), Ct);

        loaded.Should().ContainSingle().Which.Value.Should().Be(new Item("made"));
        node.LibraryBackend.LastFill!.ObservedStale.Should().BeSameAs(stale);
    }

    [Fact]
    public async Task Batch_reread_keeps_a_refilled_local_entry_when_the_source_is_unavailable()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var cache = node.Router.Get<Item>(CacheName);
        source.Put("refilled", new Item("before"));
        await node.Cache.TryGetAsync("refilled", Ct);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        source.BeforeBatchRead = async token =>
        {
            entered.TrySetResult();
            await finish.Task.WaitAsync(token);
        };

        var read = cache.GetAsync(["refilled", "missing"], Ct).AsTask();
        try
        {
            await entered.Task.WaitAsync(Ct);
            await node.Cache.SetAsync("refilled", new Item("after"), cancellationToken: Ct);
            (await node.Cache.TryGetAsync("refilled", Ct)).Should().Be(new Item("after"));
            source.ReadFailures["refilled"] = SourceRead<Item>.Unavailable;
        }
        finally
        {
            finish.TrySetResult();
        }

        (await read).Select(pair => pair.Value).Should().Equal(new Item("after"), null);
        source.BatchReads.Should().Be(1);
    }
    [Fact]
    public async Task Duplicate_factory_entries_count_one_shared_local_winner()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        using var meter = new MeterCollector(CacheName);
        var winner = new Item("current");
        KeyValuePair<CacheKey, int>[] entries = [new("same", 1), new("same", 2)];
        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (_, token) =>
            {
                await node.Cache.SetAsync("same", winner, cancellationToken: token);
                (await node.Cache.TryGetAsync("same", token)).Should().Be(winner);
                return [new(1, new Item("generated"))];
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(winner, winner);
        meter.Count(RouterTelemetry.RouterLocalHit).Should().Be(1);
    }

    [Fact]
    public async Task A_batch_can_take_a_slot_released_by_a_timed_out_point_publish()
    {
        var timeout = TimeSpan.FromSeconds(19);
        var bridge = new HeldBridge();
        var node = await OpenAsync(new InPlaceSource(), bridge: bridge, bridgeMaxPending: 1, sourceTimeout: timeout);
        var point = node.Cache.RemoveAsync("first", Ct).AsTask();
        try
        {
            await bridge.FirstEntered.Task.WaitAsync(Ct);
            await node.Time.WaitForTimerWhileRunningAsync(timeout, point, Ct);
            Clock.Advance(timeout);
            (await point).Should().Be(WriteOutcome.Committed);

            var batch = node.Router.Get<Item>(CacheName).RemoveAsync(["second", "third"], Ct).AsTask();
            await node.Time.WaitForTimerWhileRunningAsync(timeout, batch, Ct);
            bridge.SecondEntered.Task.IsCompleted.Should().BeFalse();
            bridge.Release.TrySetResult();
            (await batch).Should().BeTrue();
            bridge.Calls.Should().Be(3);
        }
        finally
        {
            bridge.Release.TrySetResult();
        }
    }

    [Fact]
    public async Task Three_batch_slices_share_one_bridge_timeout()
    {
        var timeout = TimeSpan.FromSeconds(19);
        var bridge = new HeldBridge();
        var node = await OpenAsync(new InPlaceSource(), bridge: bridge, bridgeMaxPending: 1, sourceTimeout: timeout);
        var batch = node.Router.Get<Item>(CacheName).RemoveAsync(["first", "second", "third"], Ct).AsTask();
        try
        {
            await bridge.FirstEntered.Task.WaitAsync(Ct);
            await node.Time.WaitForTimerWhileRunningAsync(timeout, batch, Ct);
            Clock.Advance(timeout);
            (await batch).Should().BeTrue();
            bridge.Calls.Should().Be(1);
        }
        finally
        {
            bridge.Release.TrySetResult();
        }
    }

    [Fact]
    public async Task Each_admitted_bridge_slice_has_its_own_send_timeout()
    {
        var timeout = TimeSpan.FromSeconds(20);
        var bridge = new ScheduledBridge();
        var keys = new CacheKey[] { "first", "second", "third" };
        var node = await OpenAsync(new InPlaceSource(), bridge: bridge, bridgeMaxPending: 1, sourceTimeout: timeout);
        var batch = node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct).AsTask();
        try
        {
            for (var i = 0; i < keys.Length; i++)
            {
                var (token, release) = await bridge.Entered.Reader.ReadAsync(Ct);
                Clock.Advance(TimeSpan.FromSeconds(12));
                token.IsCancellationRequested.Should().BeFalse();
                release.SetResult();
            }

            (await batch).Should().BeTrue();
        }
        finally
        {
            bridge.Stop.TrySetResult();
        }
    }

    private static CachePolicy StalePolicy(bool allowReads) => new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeAllowStaleReads = allowReads,
        FailSafeMaxStaleAge = TimeSpan.FromMinutes(1),
    };

    private sealed class ScheduledBridge : IChannelBridge
    {
        public System.Threading.Channels.Channel<(CancellationToken Token, TaskCompletionSource Release)> Entered { get; } =
            System.Threading.Channels.Channel.CreateUnbounded<(CancellationToken, TaskCompletionSource)>();

        public TaskCompletionSource Stop { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask PublishAsync(BridgeMessage message, CancellationToken cancellationToken)
        {
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await Entered.Writer.WriteAsync((cancellationToken, release), cancellationToken);
            await Task.WhenAny(release.Task, Stop.Task);
        }

        public IDisposable Subscribe(Action<BridgeMessage> onMessage) => new EmptyBridgeSubscription();
    }

    private sealed class EmptyBridgeSubscription : IDisposable
    {
        public void Dispose()
        {
        }
    }

    private sealed class HeldBridge : IChannelBridge
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public TaskCompletionSource FirstEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask PublishAsync(BridgeMessage message, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _calls);
            if (message.Key == "first")
            {
                FirstEntered.SetResult();
                await Release.Task;
            }
            else
            {
                SecondEntered.TrySetResult();
            }
        }

        public IDisposable Subscribe(Action<BridgeMessage> onMessage) => new EmptySubscription();

        private sealed class EmptySubscription : IDisposable
        {
            public void Dispose()
            {
            }
        }
    }
}
