using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>A fill after a miss writes only an absent key, answers with the value found, and is refused when its key changed while its generator ran.</summary>
public class SafeFillTests
{
    private static readonly CacheKey Key = new("k");
    private static readonly CachePolicy Policy = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10) };
    private static readonly TimeSpan LocalLifetime = TimeSpan.FromMilliseconds(100);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Nodes_that_miss_together_return_and_keep_the_value_stored_first()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            await release.Task;
            return "from-a";
        }

        var slow = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct).AsTask();

        (await b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("from-b"), Policy, Ct)).Should().Be("from-b");
        release.SetResult();

        (await slow).Should().Be("from-b", "the key was stored while a's generator ran, so a's value is discarded");
        var reads = a.Inner.SingleReads;
        (await a.Cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("from-b");
        a.Inner.SingleReads.Should().Be(reads, "the stored value is kept locally");
        peers.Store.Values["k"].Should().Be("from-b");
        a.Published.Should().BeEmpty("a fill is quiet, a lost one too");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_whose_key_was_removed_while_its_generator_ran_stores_and_keeps_nothing(bool byPeer)
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            await release.Task;
            return "generated";
        }

        var slow = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct).AsTask();

        await (byPeer ? b : a).Cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();

        (await slow).Should().Be("generated", "the caller still gets what its generator made");
        peers.Store.Values.Should().BeEmpty("the removal came after the generator started, so what it made may be older than the removal");
        (await a.Cache.GetAsync<string>(Key, Policy, Ct)).Should().BeNull("nothing was kept locally either");
    }

    [Fact]
    public async Task A_fill_whose_key_was_written_while_its_generator_ran_leaves_the_written_value()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            await release.Task;
            return "generated";
        }

        var slow = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct).AsTask();

        (await a.Cache.SetAsync<string>(Key, "set", Policy, Ct)).Should().BeTrue();
        release.SetResult();

        (await slow).Should().Be("generated");
        a.Inner.Fills.Should().Be(0, "the key changed after its generator started, so the fill left it to the change");
        peers.Store.Values["k"].Should().Be("set");
        (await a.Cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("set");
    }

    [Fact]
    public async Task A_value_a_fill_stored_is_not_kept_locally_when_a_peer_overwrites_it_before_the_keep()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        var landed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = landed.Task;
        var fill = a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("generated"), Policy, Ct).AsTask();
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.ContainsKey("k"));

        (await b.Cache.SetAsync<string>(Key, "peer", Policy, Ct)).Should().BeTrue();
        landed.SetResult();

        (await fill).Should().Be("generated");
        (await a.Cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("peer", "the fill's keep was refused, so the read goes to the store");
    }

    [Fact]
    public async Task A_background_fill_that_finds_the_key_stored_replaces_the_copy_it_kept_ahead_of_the_write()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var policy = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true };
        Task<string?> Generate(CancellationToken _)
        {
            peers.Store.WriteQuietly("k", "stored");
            return Task.FromResult<string?>("generated");
        }

        var stored = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.AfterCommit = _ =>
        {
            if (a.Local.TryGetValue("k", out var entry) && entry is ICacheEntry<string?> { Value: "stored" })
            {
                stored.TrySetResult();
            }
        };
        (await a.Cache.GetOrAddAsync<string>(Key, Generate, policy, Ct)).Should().Be("generated", "the call returned before the write");
        var reads = a.Inner.SingleReads;
        await stored.Task.WaitAsync(Ct);

        (await a.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("stored", "the copy kept ahead of the write was replaced by the stored value");
        peers.Store.Values["k"].Should().Be("stored", "the fill did not overwrite it");
        a.Inner.SingleReads.Should().Be(reads, "both copies were local");
        a.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task A_late_fail_safe_value_that_finds_the_key_stored_keeps_the_stored_value_and_announces_nothing()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var a = peers.Add("a", telemetry: telemetry, clock: _clock, localClock: _clock);
        var policy = new CachePolicy { FailSafeEnabled = true, LocalExpiration = LocalLifetime, FailSafeTimeout = TimeSpan.FromMilliseconds(50) };
        (await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("v1"), policy, Ct)).Should().Be("v1");
        await a.Settled();
        peers.Store.Values.Clear();
        _clock.Advance(LocalLifetime * 2);
        var release = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = a.Cache.GetOrAddAsync<string>(Key, _ => release.Task, policy, Ct).AsTask();
        _clock.HasTimers.Should().BeTrue();
        _clock.Advance(TimeSpan.FromSeconds(1));
        (await call).Should().Be("v1");

        peers.Store.WriteQuietly("k", "v2");
        var announced = a.Published.Count;
        release.SetResult("late");
        await telemetry.Changes.WaitUntil(() => telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"));
        await CachePeers.BackgroundSettled(a.Cache);

        a.Published.Should().HaveCount(announced, "a late value that lost the write is not announced");
        peers.Store.Values["k"].Should().Be("v2", "the late value did not overwrite what a peer stored");
        var reads = a.Inner.SingleReads;
        (await a.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("v2");
        a.Inner.SingleReads.Should().Be(reads, "the stored value is kept locally");
    }

    [Fact]
    public async Task A_late_fail_safe_value_that_wins_the_write_is_announced()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var a = peers.Add("a", telemetry: telemetry, clock: _clock, localClock: _clock);
        var policy = new CachePolicy { FailSafeEnabled = true, LocalExpiration = LocalLifetime, FailSafeTimeout = TimeSpan.FromMilliseconds(50) };
        (await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("v1"), policy, Ct)).Should().Be("v1");
        await a.Settled();
        peers.Store.Values.Clear();
        _clock.Advance(LocalLifetime * 2);
        var release = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = a.Cache.GetOrAddAsync<string>(Key, _ => release.Task, policy, Ct).AsTask();
        _clock.HasTimers.Should().BeTrue();
        _clock.Advance(TimeSpan.FromSeconds(1));
        (await call).Should().Be("v1");
        var announced = a.Published.Count;

        release.SetResult("late");
        await telemetry.Changes.WaitUntil(() => telemetry.Events.Any(e => e.Name == "uipath.caching.fail_safe.background"));
        await CachePeers.BackgroundSettled(a.Cache);

        peers.Store.Values["k"].Should().Be("late");
        a.Published.Should().HaveCount(announced + 1, "peers in a cooldown serve the value it replaces");
    }

    [Fact]
    public async Task A_batch_fill_leaves_a_key_a_peer_stored_and_writes_the_others()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<KeyValuePair<long, string?>[]> Generate(long[] states, CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return [.. states.Select(s => new KeyValuePair<long, string?>(s, $"gen:{s}"))];
        }

        var call = a.Cache.GetOrAddAsync<string, long>([new("a", 1L), new("b", 2L)], Generate, Policy, Ct).AsTask();
        await started.Task.WaitAsync(Ct);
        peers.Store.WriteQuietly("a", "peer-a");
        release.SetResult();

        var result = await call;

        result.Single(r => r.Key == 1L).Value.Should().Be("peer-a", "the key a peer stored first is the answer");
        result.Single(r => r.Key == 2L).Value.Should().Be("gen:2");
        peers.Store.Values["a"].Should().Be("peer-a");
        peers.Store.Values["b"].Should().Be("gen:2");
        var reads = a.Inner.SingleReads + a.Inner.BatchReads;
        (await a.Cache.GetAsync<string>("a", Policy, Ct)).Should().Be("peer-a");
        (await a.Cache.GetAsync<string>("b", Policy, Ct)).Should().Be("gen:2");
        (a.Inner.SingleReads + a.Inner.BatchReads).Should().Be(reads, "both are kept locally");
    }

    [Fact]
    public async Task A_rehydration_does_not_overwrite_a_write_that_landed_while_its_generator_ran()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var b = peers.Add("b", telemetry: telemetry);
        var policy = Rehydrating();
        peers.Store.WriteQuietly("k", "old");
        peers.Store.Remaining["k"] = TimeSpan.FromMinutes(2);
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return "generated";
        }

        await b.Cache.GetOrAddAsync<string>(Key, Generate, policy, Ct);
        await started.Task.WaitAsync(Ct);
        peers.Store.WriteQuietly("k", "peer");
        var announced = b.Published.Count;
        release.SetResult();
        await telemetry.Changes.WaitUntil(() => telemetry.Events.Any(e => e.Name == "uipath.caching.rehydrate.succeeded"));
        await b.Settled();

        peers.Store.Values["k"].Should().Be("peer", "the rehydration compared against what its read saw, which a write has since replaced");
        b.Published.Should().HaveCount(announced, "a rehydration that lost announces nothing");
    }

    [Fact]
    public async Task A_rehydration_over_an_unchanged_value_writes_and_announces()
    {
        using var peers = new CachePeers(_clock);
        var b = peers.Add("b");
        var policy = Rehydrating();
        peers.Store.WriteQuietly("k", "old");
        peers.Store.Remaining["k"] = TimeSpan.FromMinutes(2);
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        var announced = b.Published.Count;

        await b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("generated"), policy, Ct);
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values["k"] as string == "generated");
        await b.Settled();

        b.Published.Should().HaveCount(announced + 1);
        PeerChanges.Of(b.Published.Last()).Should().Be(PeerChangeKinds.None, "a generated value is no write");
    }

    [Fact]
    public async Task A_fill_waiting_for_its_turn_sends_no_command_when_a_change_lands_while_it_waits()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var background = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true };
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = hold.Task;

        // The first fill is detached and held, so the key's next write waits for it.
        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("first"), background, Ct);
        a.Local.Remove(Key.Name);
        peers.Store.Values.TryRemove("k", out _).Should().BeTrue();
        var fills = a.Inner.Fills;

        var waiting = a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("second"), Policy, Ct).AsTask();
        waiting.IsCompleted.Should().BeFalse("the fill waits behind the held write");
        var removal = a.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        hold.SetResult();

        (await waiting).Should().Be("second");
        await removal;
        a.Inner.Fills.Should().Be(fills, "the key changed after the generator and before the command, which the fill checks just before it");
    }
    [Fact]
    public async Task A_fill_refused_for_a_change_during_its_generator_is_counted_as_superseded_once()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var a = peers.Add("a", telemetry: telemetry);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            await release.Task;
            return "generated";
        }

        var slow = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct).AsTask();
        await a.Cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();
        await slow;

        Superseded(telemetry).Should().Be(1);
        telemetry.Metrics.Count(m => m.Name == "uipath.caching.background_write.fill_refused" && m.Properties!["reason"] != "superseded").Should().Be(0);
    }

    [Fact]
    public async Task A_batch_fill_is_one_call_and_leaves_out_a_key_changed_while_its_generator_ran()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<KeyValuePair<long, string?>[]> Generate(long[] states, CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return [.. states.Select(s => new KeyValuePair<long, string?>(s, $"gen:{s}"))];
        }

        var call = a.Cache.GetOrAddAsync<string, long>([new("a", 1L), new("b", 2L), new("c", 3L)], Generate, Policy, Ct).AsTask();
        await started.Task.WaitAsync(Ct);
        (await a.Cache.SetAsync<string>("a", "set", Policy, Ct)).Should().BeTrue();
        release.SetResult();

        var result = await call;

        result.Single(r => r.Key == 1L).Value.Should().Be("gen:1", "the caller still gets what its generator made");
        peers.Store.Values["a"].Should().Be("set", "the changed key is left to the change");
        peers.Store.Values["b"].Should().Be("gen:2");
        peers.Store.Values["c"].Should().Be("gen:3");
        a.Inner.FillBatches.Should().Be(1, "the keys that are filled go in one call");
        a.Inner.Fills.Should().Be(2);
        (await a.Cache.GetAsync<string>("a", Policy, Ct)).Should().Be("set", "nothing generated was kept for the changed key");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_generator_that_throws_or_is_canceled_leaves_no_fill_watch(bool cancels)
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        using var cts = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken token)
        {
            started.TrySetResult();
            await release.Task.WaitAsync(token);
            throw new InvalidOperationException("generator failed");
        }

        var call = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, cts.Token).AsTask();
        await started.Task.WaitAsync(Ct);
        a.Cache.FillsWatched.Should().BeTrue("the generator is running");

        if (cancels)
        {
            await cts.CancelAsync();
        }
        else
        {
            release.SetResult();
        }

        await IgnoreFailure(call);

        a.Cache.FillsWatched.Should().BeFalse("the watch ends with the generator, however it ends");
    }

    [Fact]
    public async Task A_rehydration_whose_key_expired_while_its_generator_ran_fills_the_absent_key()
    {
        using var peers = new CachePeers(_clock);
        var b = peers.Add("b");
        var policy = Rehydrating();
        peers.Store.WriteQuietly("k", "old");
        peers.Store.Remaining["k"] = TimeSpan.FromMinutes(2);
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return "generated";
        }

        await b.Cache.GetOrAddAsync<string>(Key, Generate, policy, Ct);
        await started.Task.WaitAsync(Ct);
        peers.Store.Values.TryRemove("k", out _).Should().BeTrue();
        release.SetResult();

        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue("k", out var stored) && stored as string == "generated");
        await b.Settled();
        peers.Store.Values["k"].Should().Be("generated", "the key was gone when the compare lost, so the value fills it");
    }

    [Fact]
    public async Task A_rehydration_that_found_its_key_absent_fills_it()
    {
        using var peers = new CachePeers(_clock);
        var b = peers.Add("b");
        var policy = Rehydrating();
        peers.Store.WriteQuietly("k", "old");
        peers.Store.Remaining["k"] = TimeSpan.FromMinutes(2);
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        peers.Store.Values.TryRemove("k", out _).Should().BeTrue();

        await b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("generated"), policy, Ct);

        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue("k", out var stored) && stored as string == "generated");
        peers.Store.Values["k"].Should().Be("generated");
    }

    [Fact]
    public async Task A_background_fill_waiting_in_the_queue_sends_no_command_when_a_peer_removed_the_key_meanwhile()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        var background = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true };
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = hold.Task;

        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("first"), background, Ct);
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.ContainsKey("k"));
        a.Local.Remove(Key.Name);
        peers.Store.Values.TryRemove("k", out _).Should().BeTrue();
        var fills = a.Inner.Fills;

        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("second"), background, Ct);
        a.Cache.FillsWatched.Should().BeTrue("the queued fill keeps its watch past its generator");
        await b.Cache.RemoveAsync<string>(Key, Ct);
        hold.SetResult();
        await a.Settled();

        a.Inner.Fills.Should().Be(fills, "the key was removed after the generator and before the queued command, which the fill checks just before it");
        peers.Store.Values.Should().BeEmpty("the removal stands");
        a.Cache.FillsWatched.Should().BeFalse("the watch ends with the queued write");
    }

    [Fact]
    public async Task A_background_fill_that_a_newer_one_replaces_in_the_queue_leaves_no_watch()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        var background = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true };
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = hold.Task;

        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("first"), background, Ct);
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.ContainsKey("k"));
        a.Local.Remove(Key.Name);
        peers.Store.Values.TryRemove("k", out _).Should().BeTrue();
        var fills = a.Inner.Fills;
        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("second"), background, Ct);
        a.Local.Remove(Key.Name);
        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("third"), background, Ct);
        hold.SetResult();
        await a.Settled();

        a.Inner.Fills.Should().Be(fills + 1, "the second fill was replaced in the queue by the third");
        peers.Store.Values["k"].Should().Be("third");
        a.Cache.FillsWatched.Should().BeFalse("a fill that never ran gives its watch back");
    }

    [Fact]
    public async Task A_fill_that_finds_an_unreadable_value_replaces_it_only_while_it_is_what_was_read()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        peers.Store.Values["k"] = CachePeers.SharedStore.Unreadable;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return "generated";
        }

        var slow = a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct).AsTask();
        await started.Task.WaitAsync(Ct);
        var landed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterNextRead = landed.Task;
        release.SetResult();

        await a.Inner.Changes.WaitUntil(() => a.Inner.AfterNextRead is null);
        slow.IsCompleted.Should().BeFalse("the fill reads the unreadable value before it replaces it");
        peers.Store.WriteQuietly("k", "peer");
        landed.SetResult();

        (await slow).Should().Be("peer", "the write that landed since the read is the answer");
        peers.Store.Values["k"].Should().Be("peer", "an unreadable value is replaced only while it is still what was read");
    }

    [Fact]
    public async Task A_fill_whose_conditional_heal_loses_to_a_removal_does_not_write_the_key_again()
    {
        using var peers = new CachePeers(_clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        peers.Store.Values["k"] = CachePeers.SharedStore.Unreadable;
        a.Inner.BeforeStampedWrite = async () =>
        {
            a.Inner.BeforeStampedWrite = null;
            await b.Cache.RemoveAsync<string>(Key, Ct);
        };

        (await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("generated"), Policy, Ct)).Should().Be("generated", "the caller still gets what its generator made");

        peers.Store.Values.ContainsKey("k").Should().BeFalse("the peer removed the key while the heal compared, and the fill leaves it removed");
    }

    [Fact]
    public async Task A_fill_that_finds_an_unreadable_value_replaces_it()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a");
        peers.Store.Values["k"] = CachePeers.SharedStore.Unreadable;

        (await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("generated"), Policy, Ct)).Should().Be("generated");

        peers.Store.Values["k"].Should().Be("generated", "a fill that left the unreadable value would never heal it");
        (await a.Cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("generated");
    }

    [Fact]
    public async Task A_rehydration_whose_adoption_read_failed_fills_only_an_absent_key()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var b = peers.Add("b", telemetry: telemetry);
        var policy = Rehydrating();
        peers.Store.WriteQuietly("k", "old");
        peers.Store.Remaining["k"] = TimeSpan.FromMinutes(2);
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            return "generated";
        }

        b.Inner.ReadThrows = true;
        await b.Cache.GetOrAddAsync<string>(Key, Generate, policy, Ct);
        await started.Task.WaitAsync(Ct);
        peers.Store.WriteQuietly("k", "peer");
        release.SetResult();
        await telemetry.Changes.WaitUntil(() => telemetry.Events.Any(e => e.Name == "uipath.caching.rehydrate.succeeded"));
        await b.Settled();

        peers.Store.Values["k"].Should().Be("peer", "with nothing read to compare against, the value fills an absent key only");
    }
    private static double Superseded(RecordingTelemetryProvider telemetry) =>
        telemetry.Metrics.Where(m => m.Name == "uipath.caching.background_write.fill_refused" && m.Properties!["reason"] == "superseded").Sum(m => m.Value);

    private static async Task IgnoreFailure(Task task)
    {
        try
        {
            await task;
        }
        catch (Exception ex) when (ex is InvalidOperationException or OperationCanceledException)
        {
            // The outcome is not what the test is about.
        }
    }
    private static CachePolicy Rehydrating() => new()
    {
        DistributedExpiration = TimeSpan.FromMinutes(10),
        LocalExpiration = TimeSpan.FromMinutes(10),
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions
        {
            Threshold = 0.75,
            BaseCooldown = TimeSpan.FromSeconds(1),
            MaxCooldown = TimeSpan.FromMinutes(5),
            TimeoutFraction = 0.5,
            Name = "safe-fill",
        },
    };
}
