#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>The opt-in background write on the hash cache, with the guarantees of the single-key cache.</summary>
public class MultilayerHashCacheBackgroundWriteTests
{
    private static readonly CachePolicy Awaited = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };

    private static readonly CachePolicy Background = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30), BackgroundDistributedWrite = true };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_background_set_returns_with_the_hash_local_and_the_write_issued_but_not_finished()
    {
        using var h = new Rig();
        var gate = h.Gate("k");

        (await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();

        h.Log.Should().Equal("write:k=v");
        h.Local("k").Should().Be("v");
        gate.SetResult(true);
        await h.SettledAsync();
        h.Log.Should().Equal("write:k=v", "event:k");
        h.WrittenWhenPublished.Should().Equal(true);
    }

    [Theory]
    [InlineData("set")]
    [InlineData("fill")]
    [InlineData("merge")]
    public async Task A_peer_write_during_a_pending_background_write_refreshes_the_provisional_hash(string write)
    {
        var clock = new ManualTimeProvider();
        var telemetry = new RecordingTelemetryProvider();
        using var c = new PeerCluster();
        // No timeout: the gates below hold the refresh read for as long as the test needs, which a slow runner can stretch past one.
        var (a, b) = (c.Add("a", clock: clock), c.Add("b", timeout: Timeout.InfiniteTimeSpan, clock: clock, telemetry: telemetry));
        var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Dictionary<string, string?> provisional;

        try
        {
            if (write == "merge")
            {
                (await a.Cache.SetAsync<string>("k", Fields("a"), Awaited, Ct)).Should().BeTrue();
                (await b.Cache.GetAsync<string>("k", Awaited, Ct)).Should().BeEquivalentTo(Fields("a"));
                b.Inner.AfterWrite = _ => Written(written, writeGate);
                (await b.Cache.SetAsync<string>("k", new Dictionary<string, string?> { ["x"] = "9" }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Background, Ct)).Should().BeTrue();
                provisional = new() { ["f"] = "a", ["x"] = "9" };
            }
            else
            {
                b.Inner.AfterWrite = _ => Written(written, writeGate);
                if (write == "fill")
                {
                    (await b.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("b")), Background, Ct))["f"].Should().Be("b");
                }
                else
                {
                    (await b.Cache.SetAsync<string>("k", Fields("b"), Background, Ct)).Should().BeTrue();
                }

                provisional = Fields("b");
            }

            // The provisional write reached the store and waits to answer: it stays in flight until the write gate opens.
            await written.Task.WaitAsync(Ct);
            c.Redis.Fields().Should().BeEquivalentTo(provisional);
            var reads = b.InnerReads;
            b.Inner.ReadHold = readGate.Task;
            (await a.Cache.SetAsync<string>("k", Fields("peer"), Awaited, Ct)).Should().BeTrue();

            // The peer's write must keep the still-pending provisional hash for a refresh, not drop it.
            Held(b).Should().BeEquivalentTo(provisional);

            // The first refresh read starts while the write is in flight; the write then promotes and leaves its turn before that read answers.
            await b.Inner.Changed.UntilAsync(() => b.InnerReads == reads + 1, Ct);
            CachePeers.WriteInFlight(b.Cache, "k").Should().BeTrue();
            writeGate.SetResult();
            await CacheWork.SnapshotAsync(b.Cache);
            Held(b).Should().BeEquivalentTo(provisional);

            // The first read is declined, as the write moved the key under it; the retry finds no write in flight and keeps the peer's hash.
            readGate.SetResult();
            await telemetry.Signal.UntilAsync(() => b.Cache.RunsInFlight == 0, Ct);

            Held(b).Should().BeEquivalentTo(Fields("peer"));
            b.InnerReads.Should().Be(reads + 2);
        }
        finally
        {
            writeGate.TrySetResult();
            readGate.TrySetResult();
            await telemetry.Signal.UntilAsync(() => b.Cache.RunsInFlight == 0, Ct);
        }
    }

    [Fact]
    public async Task A_background_set_with_options_returns_before_its_write_finishes()
    {
        using var h = new Rig();
        var gate = h.Gate("k");

        (await h.Cache.SetAsync<string>("k", Fields("v"), new HashCacheEntryOptions(h.Clock.GetUtcNow().AddMinutes(5)), Background, Ct)).Should().BeTrue();

        h.Log.Should().Equal("write:k=v");
        gate.SetResult(true);
        await h.SettledAsync();
        h.Log.Should().Equal("write:k=v", "event:k");
    }

    [Fact]
    public async Task A_background_set_is_promoted_to_the_normal_lifetime_once_the_write_lands()
    {
        using var h = new Rig();

        await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);
        await h.SettledAsync();
        h.Clock.Advance(TimeSpan.FromMinutes(5));

        h.Local("k").Should().Be("v");
        h.Clock.Advance(TimeSpan.FromMinutes(6));
        h.Local("k").Should().BeNull();
    }

    [Fact]
    public async Task A_background_set_the_inner_tier_refuses_stays_local_for_the_cap_only_and_sends_no_event()
    {
        using var h = new Rig { WriteResult = false };

        (await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();
        await h.SettledAsync();

        h.Log.Should().Equal("write:k=v");
        h.Clock.Advance(TimeSpan.FromSeconds(29));
        h.Local("k").Should().Be("v");
        h.Clock.Advance(TimeSpan.FromSeconds(2));
        h.Local("k").Should().BeNull();
        h.Telemetry.Received(1).TrackEvent("uipath.caching.background_write.failed", Arg.Any<TelemetryTags<string>>(), Arg.Any<TelemetryTags<double>>());
    }

    [Fact]
    public async Task A_background_set_whose_write_throws_is_counted_and_stays_local_for_the_cap_only()
    {
        using var h = new Rig { WriteThrows = true };

        (await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();
        await h.SettledAsync();

        h.Telemetry.Received(1).TrackEvent("uipath.caching.background_write.failed", Arg.Any<TelemetryTags<string>>(), Arg.Any<TelemetryTags<double>>());
        h.Clock.Advance(TimeSpan.FromSeconds(31));
        h.Local("k").Should().BeNull();
    }

    [Fact]
    public async Task A_background_set_whose_event_is_refused_is_counted_and_still_promoted()
    {
        using var h = new Rig { PublishResult = false };

        (await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();
        await h.SettledAsync();

        h.Telemetry.Received(1).TrackEvent("uipath.caching.background_write.failed", Arg.Any<TelemetryTags<string>>(), Arg.Any<TelemetryTags<double>>());
        h.Clock.Advance(TimeSpan.FromMinutes(5));
        h.Local("k").Should().Be("v");
    }

    [Fact]
    public async Task A_promotion_does_not_overwrite_a_newer_local_value()
    {
        using var h = new Rig();
        var first = h.Gate("k", "a");
        h.Gate("k", "b");

        await h.Cache.SetAsync<string>("k", Fields("a"), Background, Ct);
        await h.Cache.SetAsync<string>("k", Fields("b"), Background, Ct);
        first.SetResult(true);
        await h.UntilAsync(() => h.Log.Contains("event:k"));

        h.Local("k").Should().Be("b");
        h.ReleaseAll();
        await h.SettledAsync();
        h.Local("k").Should().Be("b");
    }

    [Fact]
    public async Task A_remove_the_caller_cancels_mid_delete_still_announces_the_invalidation()
    {
        using var h = new Rig();
        using var cancelled = new CancellationTokenSource();
        h.OnRemove = () =>
        {
            cancelled.Cancel();
            return Task.FromException<bool>(new OperationCanceledException(cancelled.Token));
        };

        (await h.Cache.RemoveAsync<string>("k", cancelled.Token)).Should().BeFalse();

        h.Log.Should().Contain("event:k", "the delete may have landed before the cancel, and a peer drops its copy on this event");
    }

    [Fact]
    public async Task A_set_the_caller_cancels_mid_write_answers_false_without_announcing_and_keeps_nothing_new()
    {
        using var h = new Rig();
        using var cancelled = new CancellationTokenSource();
        await h.Cache.SetAsync<string>("k", Fields("old"), Awaited, Ct);
        h.Local("k").Should().Be("old");
        h.OnWrite = token =>
        {
            cancelled.Cancel();
            return Task.FromException<bool>(new OperationCanceledException(token));
        };

        (await h.Cache.SetAsync<string>("k", Fields("new"), Awaited, cancelled.Token)).Should().BeFalse();

        h.Log.Should().NotContain(e => e == "event:k" && h.Log.IndexOf(e) > h.Log.IndexOf("write:k=new"));
        h.Local("k").Should().NotBe("new");
    }

    [Fact]
    public async Task A_remove_after_a_background_set_waits_for_it_and_leaves_nothing_local()
    {
        using var h = new Rig();
        var gate = h.Gate("k");
        await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);

        var remove = h.Cache.RemoveAsync<string>("k", Ct).AsTask();

        remove.IsCompleted.Should().BeFalse("the unlink must not overtake the write it follows");
        gate.SetResult(true);
        (await remove).Should().BeTrue();
        await h.SettledAsync();
        h.Log.Should().Equal("write:k=v", "event:k", "remove:k", "event:k");
        h.Local("k").Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_and_a_metadata_write_after_a_background_set_wait_for_it()
    {
        using var h = new Rig();
        var gate = h.Gate("k");
        await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);

        var refresh = h.Cache.RefreshAsync<string>("k", new HashCacheEntryOptions(h.Clock.GetUtcNow().AddMinutes(5)), Background, Ct).AsTask();
        var metadata = h.Cache.SetMetadataAsync<string>("k", new Dictionary<string, string?> { ["m"] = "1" }, Ct).AsTask();

        refresh.IsCompleted.Should().BeFalse();
        metadata.IsCompleted.Should().BeFalse();
        h.Log.Should().Equal("write:k=v");
        gate.SetResult(true);
        await Task.WhenAll(refresh, metadata);
        await h.SettledAsync();
    }

    [Fact]
    public async Task A_metadata_write_waiting_behind_a_background_set_throws_when_its_token_is_cancelled_and_writes_nothing()
    {
        using var h = new Rig();
        var gate = h.Gate("k");
        await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var metadata = h.Cache.SetMetadataAsync<string>("k", new Dictionary<string, string?> { ["m"] = "1" }, cancel.Token).AsTask();
        await cancel.CancelAsync();

        await FluentActions.Awaiting(() => metadata.WaitAsync(Ct)).Should().ThrowAsync<OperationCanceledException>();
        h.Local("k").Should().NotBeNull("a cancelled caller does not drop the local copy");
        gate.SetResult(true);
        await h.SettledAsync();
        h.Log.Should().NotContain("metadata:k");
    }

    [Fact]
    public async Task Background_sets_of_one_key_reach_the_inner_tier_in_the_order_they_were_issued()
    {
        using var h = new Rig();
        var first = h.Gate("k", "a");

        await h.Cache.SetAsync<string>("k", Fields("a"), Background, Ct);
        await h.Cache.SetAsync<string>("k", Fields("b"), Background, Ct);

        h.Log.Should().Equal("write:k=a");
        first.SetResult(true);
        await h.SettledAsync();
        h.Log.Should().Equal("write:k=a", "event:k", "write:k=b", "event:k");
    }

    [Fact]
    public async Task A_read_of_the_inner_tier_landing_after_a_background_set_leaves_the_set_hash_local()
    {
        using var h = new Rig();
        var reading = new TaskCompletionSource<ICacheEntry<IDictionary<string, string?>>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        h.OnRead = _ => Interlocked.Increment(ref started) == 1 ? reading.Task : null;
        var read = h.Cache.GetAsync<string>("k", Awaited, Ct).AsTask();
        await h.UntilAsync(() => Volatile.Read(ref started) == 1);

        await h.Cache.SetAsync<string>("k", Fields("v2"), Background, Ct);
        reading.SetResult(new TestCacheEntry<IDictionary<string, string?>> { Value = Fields("v1"), Expiration = h.Clock.GetUtcNow().AddHours(1) });
        await read;
        await h.SettledAsync();

        h.Local("k").Should().Be("v2");
    }

    [Fact]
    public async Task A_drain_that_gives_up_counts_an_inner_write_answering_its_cancel_with_false_as_drain_cancelled()
    {
        using var h = new Rig(new InMemoryRedisCacheOptions { BackgroundWriteDrainTimeout = TimeSpan.FromMilliseconds(200) });
        h.OnWrite = static async token =>
        {
            try
            {
                await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
            }
            catch (OperationCanceledException)
            {
                // Expected: the drain cancelled the write.
            }

            return false;
        };
        await h.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);
        await h.UntilAsync(() => h.Log.Contains("write:k=v"));

        await h.DisposeWithTimeoutAsync();
        await h.SettledAsync();

        h.Telemetry.Received(1).TrackEvent("uipath.caching.background_write.failed", Arg.Is<TelemetryTags<string>>(t => t.Any(x => x.Key == "stage" && x.Value == "drain_cancelled")), Arg.Any<TelemetryTags<double>>());
        h.Telemetry.DidNotReceive().TrackEvent("uipath.caching.background_write.failed", Arg.Is<TelemetryTags<string>>(t => t.Any(x => x.Key == "stage" && x.Value == "write")), Arg.Any<TelemetryTags<double>>());
    }

    [Fact]
    public async Task A_set_finding_no_place_free_is_written_in_the_foreground_and_the_zero_limit_turns_background_off()
    {
        using var full = new Rig(new InMemoryRedisCacheOptions { MaxBackgroundWrites = 1 });
        var first = full.Gate("k", "a");
        var other = full.Gate("other");
        await full.Cache.SetAsync<string>("k", Fields("a"), Background, Ct);

        var overflow = full.Cache.SetAsync<string>("other", Fields("x"), Background, Ct).AsTask();

        full.Log.Should().Equal("write:k=a", "write:other=x");
        overflow.IsCompleted.Should().BeFalse();
        other.SetResult(true);
        (await overflow).Should().BeTrue();
        first.SetResult(true);
        await full.SettledAsync();

        using var off = new Rig(new InMemoryRedisCacheOptions { MaxBackgroundWrites = 0 });
        var gate = off.Gate("k");
        var set = off.Cache.SetAsync<string>("k", Fields("v"), Background, Ct).AsTask();
        set.IsCompleted.Should().BeFalse();
        gate.SetResult(true);
        (await set).Should().BeTrue();
    }

    [Fact]
    public async Task The_places_are_shared_with_the_single_key_cache_options_not_the_cache()
    {
        using var h = new Rig(new InMemoryRedisCacheOptions { MaxBackgroundWrites = 1 });
        var one = h.Gate("one");
        var two = h.Gate("two");

        await h.Cache.SetAsync<string>("one", Fields("a"), Background, Ct);
        var second = h.Cache.SetAsync<string>("two", Fields("b"), Background, Ct).AsTask();

        second.IsCompleted.Should().BeFalse("the one place of this cache is taken");
        two.SetResult(true);
        await second;
        one.SetResult(true);
        await h.SettledAsync();
    }

    [Fact]
    public async Task The_background_write_does_not_use_the_callers_token()
    {
        using var h = new Rig();
        var gate = h.Gate("k");
        CancellationToken seen = default;
        h.OnToken = token => seen = token;
        using var caller = new CancellationTokenSource();

        await h.Cache.SetAsync<string>("k", Fields("v"), Background, caller.Token);
        await caller.CancelAsync();
        gate.SetResult(true);
        await h.SettledAsync();

        seen.Should().NotBe(caller.Token);
        seen.IsCancellationRequested.Should().BeFalse();
        h.Log.Should().Equal("write:k=v", "event:k");
    }

    [Fact]
    public async Task Disposing_the_cache_waits_for_the_background_writes_and_a_stuck_one_is_cancelled_after_the_timeout()
    {
        using var waiting = new Rig();
        var gate = waiting.Gate("k");
        await waiting.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);

        var dispose = waiting.Cache.DisposeAsync().AsTask();
        var syncDispose = Task.Run(waiting.Cache.Dispose, Ct);

        dispose.IsCompleted.Should().BeFalse();
        syncDispose.IsCompleted.Should().BeFalse();
        gate.SetResult(true);
        await dispose;
        await syncDispose;
        waiting.Log.Should().Equal("write:k=v", "event:k");

        using var stuck = new Rig(new InMemoryRedisCacheOptions { BackgroundWriteDrainTimeout = TimeSpan.FromMilliseconds(200) });
        var never = stuck.Gate("k");
        CancellationToken seen = default;
        stuck.OnToken = token => seen = token;
        await stuck.Cache.SetAsync<string>("k", Fields("v"), Background, Ct);

        await stuck.DisposeWithTimeoutAsync();

        seen.IsCancellationRequested.Should().BeTrue();
        never.SetResult(false);
        await stuck.SettledAsync();
    }

    [Fact]
    public async Task A_fill_returns_with_the_hash_local_while_its_write_is_pending_and_publishes_no_event()
    {
        using var h = new Rig();
        var gate = h.Gate("k");

        (await h.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("v")), Background, Ct))["f"].Should().Be("v");

        h.Log.Should().Equal("write:k=v");
        h.Local("k").Should().Be("v");
        gate.SetResult(true);
        await h.SettledAsync();
        h.Log.Should().Equal("write:k=v");
        h.Clock.Advance(TimeSpan.FromMinutes(5));
        h.Local("k").Should().Be("v");
    }

    [Fact]
    public async Task A_fill_without_the_flag_waits_for_its_write()
    {
        using var h = new Rig();
        var gate = h.Gate("k");

        var fill = h.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("v")), Awaited, Ct).AsTask();

        fill.IsCompleted.Should().BeFalse();
        gate.SetResult(true);
        (await fill)["f"].Should().Be("v");
    }

    [Fact]
    public async Task A_fill_the_inner_tier_refuses_stays_local_for_the_cap_only()
    {
        using var h = new Rig { WriteResult = false };

        await h.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("v")), Background, Ct);
        await h.SettledAsync();

        h.Clock.Advance(TimeSpan.FromSeconds(29));
        h.Local("k").Should().Be("v");
        h.Clock.Advance(TimeSpan.FromSeconds(2));
        h.Local("k").Should().BeNull();
    }

    [Fact]
    public async Task A_fill_under_the_distributed_lock_is_written_in_the_foreground()
    {
        var locks = Substitute.For<IDistributedLock>();
        locks.AcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<IAsyncDisposable>(Substitute.For<IAsyncDisposable>()));
        using var h = new Rig(distributedLock: locks);
        var gate = h.Gate("k");
        var locked = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true, Lock = new LockProfile { DistributedLockEnabled = true } };

        var fill = h.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("v")), locked, Ct).AsTask();

        fill.IsCompleted.Should().BeFalse();
        gate.SetResult(true);
        await fill;
    }

    [Fact]
    public async Task The_distributed_cache_adapter_writes_in_the_foreground_whatever_the_policy_says()
    {
        using var h = new Rig();
        var adapter = new UiPath.Caching.Distributed.UiPathDistributedCache(h.Cache, new UiPath.Caching.Distributed.UiPathDistributedCacheOptions(), new DefaultCacheKeyStrategy(), Background, NullLogger.Instance, h.Clock, tierRetainsValues: true);
        var gate = h.GateAny();

        var set = adapter.SetAsync("k", [1, 2, 3], new Microsoft.Extensions.Caching.Distributed.DistributedCacheEntryOptions { AbsoluteExpirationRelativeToNow = TimeSpan.FromMinutes(5) }, Ct);

        h.Log.Should().Equal("write:k=payload");
        set.IsCompleted.Should().BeFalse("its payload may be memory the caller reclaims on return");
        gate.SetResult(true);
        await set;
    }

    [Fact]
    public async Task The_distributed_cache_adapter_is_foreground_even_over_a_default_policy_that_turns_background_on()
    {
        var factory = Substitute.For<ICachePolicyFactory>();
        factory.Default.Returns(new CachePolicy { BackgroundDistributedWrite = true });
        factory.Resolve(Arg.Any<string>()).Returns(new CachePolicy { BackgroundDistributedWrite = true });
        factory.Keys.Returns([]);
        var wrapped = new AdapterPolicyFactory(factory);

        wrapped.Default!.BackgroundDistributedWrite.Should().BeFalse();
        wrapped.Resolve("anything")!.BackgroundDistributedWrite.Should().BeFalse();
        await Task.CompletedTask;
    }

    [Fact]
    public void The_foreground_only_factory_merges_each_policy_once_until_the_inner_one_changes()
    {
        var factory = Substitute.For<ICachePolicyFactory>();
        var first = new CachePolicy { BackgroundDistributedWrite = true };
        factory.Default.Returns(first);
        factory.Resolve("p").Returns(first);
        var wrapped = new AdapterPolicyFactory(factory);

        wrapped.Default.Should().BeSameAs(wrapped.Default);
        wrapped.Resolve("p").Should().BeSameAs(wrapped.Resolve("p"));

        var reloaded = new CachePolicy { BackgroundDistributedWrite = true, LocalExpiration = TimeSpan.FromSeconds(7) };
        factory.Default.Returns(reloaded);
        factory.Resolve("p").Returns(reloaded);

        wrapped.Default!.LocalExpiration.Should().Be(TimeSpan.FromSeconds(7));
        wrapped.Resolve("p")!.LocalExpiration.Should().Be(TimeSpan.FromSeconds(7));
        wrapped.Resolve("p")!.BackgroundDistributedWrite.Should().BeFalse();
    }

    [Theory]
    [InlineData("set")]
    [InlineData("fill")]
    [InlineData("merge")]
    public async Task A_promotion_keeps_the_entry_of_the_first_store_and_its_one_subscription(string write)
    {
        var clock = new ManualTimeProvider();
        using var cluster = new PeerCluster(clock);
        var a = cluster.Add("a", clock: clock);
        if (write == "merge")
        {
            (await a.Cache.SetAsync<string>("k", Fields("seed"), Awaited, Ct)).Should().BeTrue();
            await a.Settled();
        }

        var subscribedBefore = EntryTokens(a.Subscribers).Length;
        if (write == "fill")
        {
            (await a.Cache.GetOrAddAsync<string>("k", static _ => Task.FromResult<IDictionary<string, string?>>(Fields("v")), Background, Ct))["f"].Should().Be("v");
        }
        else if (write == "merge")
        {
            (await a.Cache.SetAsync<string>("k", new Dictionary<string, string?> { ["x"] = "2" }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Background, Ct)).Should().BeTrue();
        }
        else
        {
            (await a.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();
        }

        a.Local.TryGetValue("k", out var first).Should().BeTrue();
        var unsubscribedAfterFirstStore = EntryTokens(a.Unsubscribed).Length;
        await a.Settled();

        EntryTokens(a.Subscribers).Should().HaveCount(subscribedBefore + 1, "the promotion moves the first store's deadline rather than storing again");
        EntryTokens(a.Unsubscribed).Should().HaveCount(unsubscribedAfterFirstStore);
        clock.Advance(TimeSpan.FromSeconds(31));
        a.Local.TryGetValue("k", out var held).Should().BeTrue("the landed write took the entry past the 30 s disconnected cap");
        held.Should().BeSameAs(first);
    }

    [Fact]
    public async Task A_metadata_refresh_after_an_in_place_promotion_keeps_the_promoted_lifetime()
    {
        var clock = new ManualTimeProvider();
        using var cluster = new PeerCluster(clock);
        var a = cluster.Add("a", clock: clock);
        var b = cluster.Add("b", clock: clock);
        (await a.Cache.SetAsync<string>("k", Fields("v"), Background, Ct)).Should().BeTrue();
        await a.Settled();

        (await b.Cache.SetMetadataAsync<string>("k", new Dictionary<string, string?> { ["m"] = "1" }, Ct)).Should().BeTrue();
        await a.Settled();

        clock.Advance(TimeSpan.FromSeconds(31));
        a.Local.TryGetValue("k", out ICacheEntry<IDictionary<string, string?>>? held).Should().BeTrue("the metadata rebuild inherits the promoted connected cap");
        held!.Metadata.Should().NotBeNull().And.ContainKey("m").WhoseValue.Should().Be("1");

        clock.Advance(TimeSpan.FromMinutes(10));
        a.Local.TryGetValue("k", out _).Should().BeFalse();
    }

    private static IObserver<ICacheEvent>[] EntryTokens(List<IObserver<ICacheEvent>> observers)
    {
        lock (observers)
        {
            return [.. observers.Where(o => o is ICacheChangeToken)];
        }
    }

    private static Dictionary<string, string?> Fields(string value) => new() { ["f"] = value };

    private static IDictionary<string, string?>? Held(PeerCluster.Node node) =>
        node.Local.TryGetValue("k", out ICacheEntry<IDictionary<string, string?>>? held) ? held!.Value : null;

    /// <summary>Tells <paramref name="written"/> that a write reached the store, and holds its answer on <paramref name="gate"/>.</summary>
    private static Task Written(TaskCompletionSource written, TaskCompletionSource gate)
    {
        written.TrySetResult();
        return gate.Task;
    }

    private sealed class RecordingTopic(Rig rig) : ITopic<ICacheEvent>
    {
        public TopicKey TopicKey { get; } = new("topic");

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer) => new Nothing();

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => rig.Publish(@event);

        public void Dispose()
        {
        }

        private sealed class Nothing : IDisposable
        {
            public void Dispose()
            {
            }
        }
    }



    private sealed class Rig : IDisposable
    {
        private readonly Lock _gate = new();
        private readonly TestSignal _changed = new();
        private readonly TimeSpan _drainTimeout;
        private readonly List<TaskCompletionSource<bool>> _gates = [];
        private readonly Dictionary<string, TaskCompletionSource<bool>> _gated = [];

        public Rig(InMemoryRedisCacheOptions? options = null, IDistributedLock? distributedLock = null)
        {
            Clock = new ManualTimeProvider();
            options ??= new InMemoryRedisCacheOptions();
            _drainTimeout = options.BackgroundWriteDrainTimeout;
            Telemetry = Substitute.For<ICachingTelemetryProvider>();
            Telemetry.When(t => t.TrackEvent(Arg.Any<string>(), Arg.Any<TelemetryTags<string>>(), Arg.Any<TelemetryTags<double>>())).Do(_ => _changed.Pulse());
            var inner = RedisLikeTier.For<IHashCache>();
            ValueTaskStubs.Returns(
                inner.SetAsync<string?>(Arg.Any<CacheKey>(), Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
                call =>
                {
                    var key = call.ArgAt<CacheKey>(0).Name;
                    var values = call.ArgAt<IDictionary<string, string?>>(1);
                    var value = values.TryGetValue("f", out var f) ? f : "payload";
                    Add($"write:{key}={value}");
                    OnToken?.Invoke(call.ArgAt<CancellationToken>(4));
                    if (OnWrite is { } write)
                    {
                        return new ValueTask<bool>(write(call.ArgAt<CancellationToken>(4)));
                    }

                    return WriteThrows ? throw new InvalidOperationException("redis is down") : new ValueTask<bool>(Complete($"{key}={value}", key));
                });
            ValueTaskStubs.Returns(
                inner.SetAsync<ReadOnlyMemory<byte>>(Arg.Any<CacheKey>(), Arg.Any<IDictionary<string, ReadOnlyMemory<byte>>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
                call =>
                {
                    var key = call.ArgAt<CacheKey>(0).Name;
                    Add($"write:{key}=payload");
                    return new ValueTask<bool>(Complete($"{key}=payload", key));
                });
            ValueTaskStubs.Returns(
                inner.RemoveAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CancellationToken>()),
                call =>
                {
                    Add($"remove:{call.ArgAt<CacheKey>(0).Name}");
                    return new ValueTask<bool>(OnRemove?.Invoke() ?? Task.FromResult(true));
                });
            ValueTaskStubs.Returns(
                inner.RefreshAsync<string>(Arg.Any<CacheKey>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
                call =>
                {
                    Add($"refresh:{call.ArgAt<CacheKey>(0).Name}");
                    return new ValueTask<bool>(true);
                });
            ValueTaskStubs.Returns(
                inner.SetMetadataAsync<string>(Arg.Any<CacheKey>(), Arg.Any<IDictionary<string, string?>>(), Arg.Any<CancellationToken>()),
                call =>
                {
                    Add($"metadata:{call.ArgAt<CacheKey>(0).Name}");
                    return new ValueTask<bool>(true);
                });
            ValueTaskStubs.Returns(
                inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
                call => OnRead?.Invoke(call.ArgAt<CacheKey>(0).Name) is { } read
                    ? new ValueTask<ICacheEntry<IDictionary<string, string?>>>(read)
                    : new ValueTask<ICacheEntry<IDictionary<string, string?>>>(new TestCacheEntry<IDictionary<string, string?>> { Value = null, Expiration = DateTimeOffset.MinValue }));
            var events = Substitute.For<ICacheEventFactory>();
            events.Create(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CacheEventData>(), Arg.Any<string?>())
                .Returns(call => new TestCacheEvent { Type = call.ArgAt<string>(1), Data = call.ArgAt<CacheEventData>(2), Source = new Uri("urn:test") });
            var provider = Substitute.For<ITopicProvider>();
            provider.Enabled.Returns(true);
            provider.Create(Arg.Any<TopicKey>()).Returns(new RecordingTopic(this));
            var topics = Substitute.For<ITopicFactory>();
            topics.Get(Arg.Any<string?>()).Returns(provider);
            Cache = RunTables.Track(new MultilayerHashCache(
                KnownCacheProviderNames.InMemoryRedis,
                inner,
                new MemoryCacheFactory(Clock, NullLoggerFactory.Instance),
                NullChangeTokenFactory.Instance,
                topics,
                events,
                Telemetry,
                options,
                options,
                new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = false },
                distributedLock ?? NullDistributedLock.Instance,
                NullCachePolicyFactory.Instance,
                Clock,
                NullLogger.Instance));
        }

        public ManualTimeProvider Clock { get; }

        public MultilayerHashCache Cache { get; }

        public ICachingTelemetryProvider Telemetry { get; }

        public List<string> Log { get; } = [];

        public List<bool> WrittenWhenPublished { get; } = [];

        public bool WriteResult { get; set; } = true;

        public bool WriteThrows { get; set; }

        public bool PublishResult { get; set; } = true;

        public Action<CancellationToken>? OnToken { get; set; }

        public Func<CancellationToken, Task<bool>>? OnWrite { get; set; }

        public Func<Task<bool>>? OnRemove { get; set; }

        public Func<string, Task<ICacheEntry<IDictionary<string, string?>>>?>? OnRead { get; set; }

        public string? Local(string key) =>
            Cache.GetAsync<string>(key, Awaited, Ct).AsTask().GetAwaiter().GetResult() is { } values && values.TryGetValue("f", out var f) ? f : null;

        public TaskCompletionSource<bool> Gate(string key, string? value = null)
        {
            var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_gate)
            {
                _gates.Add(gate);
                _gated[value is null ? key : $"{key}={value}"] = gate;
            }

            return gate;
        }

        public TaskCompletionSource<bool> GateAny()
        {
            var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_gate)
            {
                _gates.Add(gate);
                _gated["*"] = gate;
            }

            return gate;
        }

        public void ReleaseAll()
        {
            lock (_gate)
            {
                foreach (var gate in _gates)
                {
                    gate.TrySetResult(true);
                }
            }
        }

        public ValueTask<bool> Publish(ICacheEvent @event)
        {
            lock (_gate)
            {
                WrittenWhenPublished.Add(Log.Count > 0 && Log[^1].StartsWith("write:", StringComparison.Ordinal));
                Log.Add($"event:{@event.Data?.Key}");
                _changed.Pulse();
            }

            return new ValueTask<bool>(PublishResult);
        }

        public Task UntilAsync(Func<bool> condition) => _changed.UntilAsync(condition, Ct);

        public Task SettledAsync() => CacheWork.CompleteAsync(Cache);

        public async Task DisposeWithTimeoutAsync()
        {
            var pending = Cache.DisposeAsync().AsTask();
            Clock.Advance(_drainTimeout);
            await pending.WaitAsync(Ct);
        }

        public void Dispose() => Cache.Dispose();

        private void Add(string entry)
        {
            lock (_gate)
            {
                Log.Add(entry);
                _changed.Pulse();
            }
        }

        private Task<bool> Complete(string keyAndValue, string key)
        {
            TaskCompletionSource<bool>? gate;
            lock (_gate)
            {
                gate = _gated.GetValueOrDefault(keyAndValue) ?? _gated.GetValueOrDefault(key) ?? _gated.GetValueOrDefault("*");
            }

            return gate is null ? Task.FromResult(WriteResult) : gate.Task.ContinueWith(_ => WriteResult, TaskScheduler.Default);
        }
    }
}
