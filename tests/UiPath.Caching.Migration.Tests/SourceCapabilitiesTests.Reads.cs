using System.Runtime.CompilerServices;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed partial class SourceCapabilitiesTests
{
    [Fact]
    public void The_legacy_read_has_its_original_size_and_record_text()
    {
        Unsafe.SizeOf<SourceRead<Item>>().Should().Be(IntPtr.Size == 8 ? 16 : 8);
        var item = new Item("value");
        SourceRead<Item>.Found(item).ToString().Should().Be($"SourceRead {{ Kind = Found, Value = {item} }}");
    }

    [Fact]
    public async Task Batch_hydration_caps_local_hits_and_pending_reads_recheck_expired_hits()
    {
        var reading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var cache = node.Router.Get<Item>(CacheName);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("hit", new Item("old"), new(deadline, deadline));
        CacheKey[] first = ["hit"];
        (await cache.GetAsync(first, Ct))[0].Value.Should().Be(new Item("old"));
        node.IsLocal("hit").Should().BeTrue();
        source.BeforeBatchRead = async token =>
        {
            reading.TrySetResult();
            await resume.Task.WaitAsync(token);
        };
        CacheKey[] second = ["hit", "missing"];
        var batch = cache.GetAsync(second, Ct).AsTask();
        await reading.Task.WaitAsync(Ct);
        Clock.Advance(TimeSpan.FromSeconds(1));
        resume.SetResult();

        (await batch).Select(pair => pair.Value).Should().Equal((Item?)null, (Item?)null);
        source.BatchReads.Should().Be(3);
        source.PointReads.Should().Be(0);
        node.IsLocal("hit").Should().BeFalse();
    }

    [Fact]
    public async Task Initial_batch_fetch_revisits_staggered_expirations_and_invalidated_local_hits()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var now = Clock.GetUtcNow();
        var replacement = new Item("replacement");
        var retained = new Item("retained");
        source.Put("first", new Item("expires first"), new(now.AddSeconds(1), null));
        source.Put("second", new Item("expires second"), new(now.AddSeconds(2), null));
        source.Put("invalidated", new Item("old"));
        source.Put("retained", retained);
        foreach (var key in new[] { "first", "second", "invalidated", "retained" })
        {
            await node.Cache.TryGetAsync(key, Ct);
        }

        source.BeforeBatchRead = async token =>
        {
            if (source.BatchReads == 1)
            {
                Clock.Advance(TimeSpan.FromSeconds(1));
            }
            else if (source.BatchReads == 2)
            {
                (await node.Cache.SetAsync("invalidated", replacement, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                Clock.Advance(TimeSpan.FromSeconds(1));
            }
        };
        CacheKey[] keys = ["first", "second", "invalidated", "retained", "missing", "invalidated"];
        using var metrics = new MeterCollector(CacheName);

        var result = await node.Router.Get<Item>(CacheName).GetAsync(keys, Ct);

        result.Select(pair => pair.Value).Should().Equal(null, null, replacement, retained, null, replacement);
        source.BatchReads.Should().Be(3);
        metrics.Count(RouterTelemetry.RouterLocalHit).Should().Be(1);
    }

    [Theory]
    [InlineData("unavailable", true)]
    [InlineData("unavailable", false)]
    [InlineData("throw", true)]
    [InlineData("short", true)]
    [InlineData("null", true)]
    public async Task A_batch_has_the_same_unavailable_policy_as_a_point_read(string failure, bool useLibrary)
    {
        var source = new InPlaceSource { BatchReadFailure = failure };
        var node = await OpenAsync(source, useLibrary);
        var cache = node.Router.Get<Item>(CacheName);
        source.ReadFailures["offline"] = SourceRead<Item>.Unavailable;
        CacheKey[] keys = ["offline"];

        if (useLibrary)
        {
            await Assert.ThrowsAsync<CacheUnavailableException>(() => cache.GetAsync(keys, Ct).AsTask());
            await Assert.ThrowsAsync<CacheUnavailableException>(() => cache.GetAsync("offline", Ct).AsTask());
        }
        else
        {
            (await cache.GetAsync(keys, Ct))[0].Value.Should().BeNull();
            (await cache.GetAsync("offline", Ct)).Should().BeNull();
        }
    }

    [Fact]
    public async Task A_point_fill_keeps_a_value_created_by_another_writer_after_the_read()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var previous = new Item("other writer");
        var result = await node.Cache.GetOrAddAsync(
            "key",
            _ =>
            {
                source.Put("key", previous);
                return Task.FromResult<Item?>(new Item("factory"));
            },
            cancellationToken: Ct);

        result.Should().Be(previous);
        source.Rows["foreign/key"].Read.Value.Should().Be(previous);
        source.PointWrites.Should().Be(0);
        Bus.Published.Should().Be(0);
    }

    [Fact]
    public async Task Get_or_add_replaces_a_logically_expired_row()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var now = Clock.GetUtcNow();
        source.Put("key", new Item("expired"), new(now, now.AddMinutes(2)));
        var fresh = new Item("fresh");

        (await node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(fresh), cancellationToken: Ct)).Should().Be(fresh);
        source.Rows["foreign/key"].Read.Value.Should().Be(fresh);
        (await node.Cache.GetOrAddAsync("key", _ => throw new InvalidOperationException("The winner should be stored."), cancellationToken: Ct)).Should().Be(fresh);
    }

    [Fact]
    public async Task Batch_get_or_add_returns_the_winner_of_a_same_router_set()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var winner = new Item("set during generation");
        KeyValuePair<CacheKey, int>[] entries = [new("contested", 1), new("uncontested", 2)];

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                states.Should().Equal(1, 2);
                (await node.Cache.SetAsync("contested", winner, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                return [new(1, new Item("lost")), new(2, new Item("kept"))];
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(winner, new Item("kept"));
        source.Rows["foreign/contested"].Read.Value.Should().Be(winner);
        source.PointReads.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Batch_get_or_add_regenerates_expired_remote_and_local_hits(bool localHit)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("hit", new Item("old"), new(deadline, deadline));
        if (localHit)
        {
            await node.Cache.TryGetAsync("hit", Ct);
        }

        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("miss", 2)];
        var calls = new List<int[]>();
        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                calls.Add(states);
                Clock.Advance(TimeSpan.FromSeconds(1));
                return Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"fresh {state}"))).ToArray());
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(new Item("fresh 1"), new Item("fresh 2"));
        calls.Select(states => string.Join(",", states)).Should().Equal("2", "1");
        source.Rows["foreign/hit"].Read.Value.Should().Be(new Item("fresh 1"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Batch_get_or_add_checks_fill_winners_after_other_fills_finish(bool guarded)
    {
        var slowFill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var winnerRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource
        {
            BeforeCreate = key => key == "slow" ? slowFill.Task : Task.CompletedTask,
            AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => winnerRead.TrySetResult())),
        };
        var node = await OpenAsync(source);
        var winner = new Item("short-lived winner");
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        KeyValuePair<CacheKey, int>[] entries = [new("contested", 1), new("slow", 2)];
        var generations = new List<int[]>();
        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                generations.Add(states);
                if (generations.Count == 1)
                {
                    if (guarded)
                    {
                        var expiry = CacheExpiry.At(deadline);
                        (await node.Cache.SetAsync("contested", winner, expiry, token)).Should().Be(WriteOutcome.Committed);
                    }

                    source.Put("contested", winner, new(deadline, deadline));
                    return [new(1, new Item("losing candidate")), new(2, new Item("slow fill"))];
                }

                return [new(1, new Item("regenerated"))];
            },
            Ct).AsTask();

        try
        {
            await winnerRead.Task.WaitAsync(Ct);
            Clock.Advance(TimeSpan.FromSeconds(1));
        }
        finally
        {
            slowFill.TrySetResult();
        }

        (await batch).Select(pair => pair.Value).Should().Equal(new Item("regenerated"), new Item("slow fill"));
        generations.Select(states => string.Join(",", states)).Should().Equal("1,2", "1");
        source.Rows["foreign/contested"].Read.Value.Should().Be(new Item("regenerated"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_expiry_retry_cannot_recreate_a_hit_invalidated_while_generating(bool clear)
    {
        var source = new ClearableSource { ClearEnabled = true };
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("invalidated", new Item("old"), new(deadline, deadline));
        KeyValuePair<CacheKey, int>[] entries = [new("invalidated", 1), new("missing", 2)];
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                if (states.Contains(2))
                {
                    entered.TrySetResult();
                    await resume.Task.WaitAsync(token);
                }

                return states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"generated {state}"))).ToArray();
            },
            Ct).AsTask();

        try
        {
            await entered.Task.WaitAsync(Ct);
            if (clear)
            {
                await node.Router.ClearAsync(CacheName, Ct);
            }
            else
            {
                (await node.Cache.RemoveAsync("invalidated", Ct)).Should().Be(WriteOutcome.Committed);
            }

            Clock.Advance(TimeSpan.FromSeconds(1));
        }
        finally
        {
            resume.TrySetResult();
        }

        await batch;
        source.Rows.ContainsKey("foreign/invalidated").Should().BeFalse();
    }

    [Fact]
    public async Task An_all_local_batch_rereads_a_hit_invalidated_before_delivery()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        source.Put("key", new Item("old"));
        source.Put("second", new Item("other"));
        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(new Item("old"));
        (await node.Cache.TryGetAsync("second", Ct)).Should().Be(new Item("other"));
        source.Put("key", new Item("new"));
        // The first hit samples the clock in the memory cache and again when checking its deadline.
        // The next sample is the second key's lookup, after the first hit has been recorded.
        Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.AfterNextRead(() => node.Cache.EvictLocal("key"))));

        var result = await node.Router.Get<Item>(CacheName).GetAsync([new CacheKey("key"), new CacheKey("second")], Ct);

        result.Select(pair => pair.Value).Should().Equal(new Item("new"), new Item("other"));
        source.BatchReads.Should().Be(1);
    }

    [Fact]
    public async Task An_expiry_retry_writes_a_new_fill_after_a_local_value_write_expires()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("expires", new Item("first"), new(deadline, deadline));
        KeyValuePair<CacheKey, int>[] entries = [new("expires", 1), new("missing", 2)];
        var replacement = new Item("local write");
        var calls = new List<int[]>();

        var values = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                calls.Add(states);
                if (states.Contains(2))
                {
                    (await node.Cache.SetAsync("expires", replacement, CacheExpiry.At(deadline), token)).Should().Be(WriteOutcome.Committed);
                    source.Put("expires", replacement, new(deadline, deadline));
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }

                return states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"generated {state}"))).ToArray();
            },
            Ct);

        calls.Select(states => string.Join(',', states)).Should().Equal("2", "1");
        values.Select(pair => pair.Value).Should().Equal(new Item("generated 1"), new Item("generated 2"));
        source.Rows["foreign/expires"].Read.Value.Should().Be(new Item("generated 1"));
    }

    [Fact]
    public async Task Locally_expired_hits_are_reread_together_before_the_factory_runs_again()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, localCap: TimeSpan.FromSeconds(1));
        var existing = new Item("live at source");
        var deadline = Clock.GetUtcNow().AddMinutes(1);
        source.Put("first", existing, new(deadline, deadline));
        source.Put("second", existing, new(deadline, deadline));
        await node.Cache.TryGetAsync("first", Ct);
        await node.Cache.TryGetAsync("second", Ct);
        KeyValuePair<CacheKey, int>[] entries = [new("first", 1), new("second", 2), new("missing", 3)];
        var candidate = new Item("generated");
        var calls = new List<int[]>();

        using var metrics = new MeterCollector(CacheName);
        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                calls.Add(states);
                Clock.Advance(TimeSpan.FromSeconds(2));
                return Task.FromResult<KeyValuePair<int, Item?>[]>([new(3, candidate)]);
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(existing, existing, candidate);
        calls.Should().ContainSingle().Which.Should().Equal(3);
        source.BatchReads.Should().Be(2);
        source.PointReads.Should().Be(2);
        metrics.Count(RouterTelemetry.RouterLocalHit).Should().Be(0);
        metrics.Count(RouterTelemetry.RouterRedisHit).Should().Be(2);
        metrics.Count(RouterTelemetry.RouterMiss).Should().Be(1);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task An_expired_local_hit_reread_follows_the_initial_source_policy(bool useLibrary, bool unavailable)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary, localCap: TimeSpan.FromSeconds(1));
        var stored = new Item("still stored");
        var generated = new Item("candidate");
        source.Put("hit", stored);
        (await node.Cache.TryGetAsync("hit", Ct)).Should().Be(stored);
        node.IsLocal("hit").Should().BeTrue();
        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("missing", 2)];
        var calls = new List<int[]>();

        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                calls.Add(states);
                if (calls.Count == 1)
                {
                    source.ReadFailures["hit"] = unavailable ? SourceRead<Item>.Unavailable : SourceRead<Item>.Unreadable;
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }

                return Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, generated)).ToArray());
            },
            Ct).AsTask();

        if (useLibrary && unavailable)
        {
            await Assert.ThrowsAsync<CacheUnavailableException>(() => batch);
            calls.Select(states => string.Join(",", states)).Should().Equal("2");
        }
        else
        {
            (await batch).Select(pair => pair.Value).Should().Equal(generated, generated);
            calls.Select(states => string.Join(",", states)).Should().Equal("2", "1");
        }

        source.BatchReads.Should().Be(2);
        source.Rows["foreign/hit"].Read.Value.Should().Be(stored);
    }

    [Fact]
    public async Task A_changed_guard_allows_regeneration_without_recreating_an_expired_local_hit()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, localCap: TimeSpan.FromSeconds(1));
        var stored = new Item("original");
        var generated = new Item("candidate");
        source.Put("hit", stored);
        (await node.Cache.TryGetAsync("hit", Ct)).Should().Be(stored);
        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("missing", 2)];
        var calls = new List<int[]>();

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                calls.Add(states);
                if (calls.Count == 1)
                {
                    (await node.Cache.RemoveAsync("hit", token)).Should().Be(WriteOutcome.Committed);
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }

                return states.Select(state => KeyValuePair.Create<int, Item?>(state, generated)).ToArray();
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(generated, generated);
        calls.Select(states => string.Join(",", states)).Should().Equal("2", "1");
        source.BatchReads.Should().Be(2);
        source.Rows.ContainsKey("foreign/hit").Should().BeFalse();
    }

    [Fact]
    public async Task Batch_get_or_add_uses_its_last_expiry_check_for_the_returned_values()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, localCap: TimeSpan.FromSeconds(1));
        var stored = new Item("live at source");
        source.Put("hit", stored);
        (await node.Cache.TryGetAsync("hit", Ct)).Should().Be(stored);
        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("missing", 2)];
        var cutoffObserved = false;

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                states.Should().Equal(2);
                Clock.AfterNextRead(() =>
                {
                    cutoffObserved = true;
                    Clock.StepUtc(TimeSpan.FromSeconds(1));
                });
                return Task.FromResult(Array.Empty<KeyValuePair<int, Item?>>());
            },
            Ct);

        cutoffObserved.Should().BeTrue();
        result.Select(pair => pair.Value).Should().Equal(stored, null);
        source.BatchReads.Should().Be(1);
    }

    [Fact]
    public async Task An_expired_source_hit_with_a_changed_guard_rereads_before_running_its_factory()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        var replacement = new Item("replacement");
        source.Put("hit", new Item("old"), new(deadline, deadline));
        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("missing", 2)];
        var calls = new List<int[]>();

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                calls.Add(states);
                if (states.Contains(2))
                {
                    (await node.Cache.SetAsync("hit", replacement, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }

                return [];
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(replacement, null);
        calls.Should().ContainSingle().Which.Should().Equal(2);
        source.BatchReads.Should().Be(2);
    }

    [Fact]
    public async Task A_local_winner_that_ages_after_regeneration_is_reread_without_another_factory_call()
    {
        var slowFill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishFill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var contestedRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource
        {
            BeforeCreate = key =>
            {
                if (key != "slow")
                {
                    return Task.CompletedTask;
                }

                slowFill.SetResult();
                return finishFill.Task;
            },
        };
        var node = await OpenAsync(source, localCap: TimeSpan.FromSeconds(1));
        var first = new Item("old");
        var winner = new Item("concurrent replacement");
        var generated = new Item("candidate");
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("contested", first, new(deadline, deadline));
        source.Put("slow", first, new(deadline, deadline));
        KeyValuePair<CacheKey, int>[] entries = [new("contested", 1), new("slow", 2), new("missing", 3)];
        var calls = new List<int[]>();
        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (states, token) =>
            {
                calls.Add(states);
                if (calls.Count == 1)
                {
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }
                else
                {
                    (await node.Cache.SetAsync("contested", winner, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                    (await node.Cache.TryGetAsync("contested", token)).Should().Be(winner);
                    node.IsLocal("contested").Should().BeTrue();
                    // The guarded local read samples the memory cache clock and then the entry deadline.
                    Clock.AfterNextRead(() => Clock.AfterNextRead(() => contestedRead.TrySetResult()));
                }

                return states.Select(state => KeyValuePair.Create<int, Item?>(state, generated)).ToArray();
            },
            Ct).AsTask();

        try
        {
            await Task.WhenAll(slowFill.Task, contestedRead.Task).WaitAsync(Ct);
            Clock.Advance(TimeSpan.FromSeconds(1));
        }
        finally
        {
            finishFill.TrySetResult();
        }

        (await batch).Select(pair => pair.Value).Should().Equal(winner, generated, generated);
        calls.Select(states => string.Join(",", states)).Should().Equal("3", "1,2");
        source.BatchReads.Should().Be(2);
        source.PointReads.Should().Be(1);
    }

    [Fact]
    public async Task A_hit_expiring_during_another_keys_retry_gets_its_own_retry()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var now = Clock.GetUtcNow();
        source.Put("first", new Item("old first"), new(now.AddSeconds(1), null));
        source.Put("second", new Item("old second"), new(now.AddSeconds(2), null));
        KeyValuePair<CacheKey, int>[] entries = [new("first", 1), new("second", 2), new("missing", 3)];
        var calls = new List<int[]>();

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                calls.Add(states);
                Clock.Advance(TimeSpan.FromSeconds(1));
                return Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"generated {state}"))).ToArray());
            },
            Ct);

        calls.Select(states => string.Join(",", states)).Should().Equal("3", "1", "2");
        result.Select(pair => pair.Value).Should().Equal(new Item("generated 1"), new Item("generated 2"), new Item("generated 3"));
        source.Rows["foreign/second"].Read.Value.Should().Be(new Item("generated 2"));
    }

    [Fact]
    public async Task A_winner_expiring_in_a_retry_is_omitted_after_its_one_retry()
    {
        var slowFill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var winnerRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new Item("first version");
        var shortWinner = new Item("new short-lived winner");
        var source = new InPlaceSource
        {
            BeforeCreate = key => key == "slow" ? slowFill.Task : Task.CompletedTask,
            AfterPointRead = () => Clock.AfterNextRead(() => Clock.AfterNextRead(() => winnerRead.TrySetResult())),
        };
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(1);
        source.Put("contested", first, new(deadline, deadline));
        source.Put("slow", first, new(deadline, deadline));
        KeyValuePair<CacheKey, int>[] entries = [new("contested", 1), new("slow", 2), new("missing", 3)];
        var calls = new List<int[]>();
        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                calls.Add(states);
                if (calls.Count == 1)
                {
                    Clock.Advance(TimeSpan.FromSeconds(1));
                }
                else
                {
                    var next = Clock.GetUtcNow().AddSeconds(1);
                    source.Put("contested", shortWinner, new(next, next));
                }

                return Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"generated {state}"))).ToArray());
            },
            Ct).AsTask();

        try
        {
            await winnerRead.Task.WaitAsync(Ct);
            Clock.Advance(TimeSpan.FromSeconds(1));
        }
        finally
        {
            slowFill.TrySetResult();
        }

        (await batch).Select(pair => pair.Value).Should().Equal(null, new Item("generated 2"), new Item("generated 3"));
        calls.Select(states => string.Join(",", states)).Should().Equal("3", "1,2");
    }

    [Fact]
    public async Task Keeping_a_fill_winner_cannot_extend_its_source_deadline_when_time_advances()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var deadline = Clock.GetUtcNow().AddSeconds(10);
        var winner = new Item("winner");

        var result = await node.Cache.GetOrAddAsync(
            "key",
            _ =>
            {
                source.Put("key", winner, new(deadline, deadline));
                source.AfterPointRead = () =>
                {
                    source.AfterPointRead = null;
                    // The first sample interprets the winner. Advance after the sample used to cap its local copy.
                    Clock.AfterNextRead(() => Clock.AfterNextRead(() => Clock.Advance(TimeSpan.FromSeconds(3))));
                };
                return Task.FromResult<Item?>(new Item("candidate"));
            },
            cancellationToken: Ct);

        result.Should().Be(winner);
        Clock.GetUtcNow().Should().Be(deadline.AddSeconds(-7));
        node.IsLocal("key").Should().BeTrue();
        Clock.Advance(deadline - Clock.GetUtcNow());
        node.IsLocal("key").Should().BeFalse();
    }

    [Fact]
    public async Task Batch_get_or_add_reads_once_and_deduplicates_fills()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        source.Put("hit", new Item("stored"));
        KeyValuePair<CacheKey, int>[] entries = [new("hit", 1), new("missing", 2), new("missing", 4)];

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                states.Should().Equal(2, 4);
                return Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"made {state}"))).ToArray());
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(new Item("stored"), new Item("made 2"), new Item("made 2"));
        source.BatchReads.Should().Be(1);
        source.PointReads.Should().Be(0);
        source.PointWrites.Should().Be(0);
    }

    [Fact]
    public async Task Batch_get_or_add_generates_for_an_unreadable_row_and_preserves_it()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var stored = new Item("stored");
        var generated = new Item("candidate");
        source.Put("key", stored);
        source.ReadFailures["key"] = SourceRead<Item>.Unreadable;
        KeyValuePair<CacheKey, int>[] entries = [new("key", 1)];

        var batch = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                states.Should().Equal(1);
                return Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, generated)]);
            },
            Ct);
        var point = await node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(generated), cancellationToken: Ct);

        batch[0].Value.Should().Be(point).And.Be(generated);
        source.Rows["foreign/key"].Read.Value.Should().Be(stored);
        Bus.Published.Should().Be(0);
    }

    [Fact]
    public async Task Batch_get_or_add_starts_distinct_fills_before_awaiting_them()
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource
        {
            BeforeCreate = key =>
            {
                (key == "first" ? first : second).SetResult();
                return resume.Task;
            },
        };
        var node = await OpenAsync(source);
        KeyValuePair<CacheKey, int>[] entries = [new("first", 1), new("second", 2)];
        var batch = node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) => Task.FromResult(states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item($"made {state}"))).ToArray()),
            Ct).AsTask();

        try
        {
            await Task.WhenAll(first.Task, second.Task).WaitAsync(Ct);
            batch.IsCompleted.Should().BeFalse();
            source.Rows.Should().BeEmpty();
        }
        finally
        {
            resume.SetResult();
        }

        (await batch).Select(pair => pair.Value).Should().Equal(new Item("made 1"), new Item("made 2"));
    }

    [Fact]
    public async Task A_cancelled_batch_read_propagates_cancellation_without_hydrating()
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource
        {
            BeforeBatchRead = token =>
            {
                entered.SetResult();
                return resume.Task.WaitAsync(token);
            },
        };
        var node = await OpenAsync(source);
        source.Put("key", new Item("old"));
        CacheKey[] keys = ["key"];

        var batch = node.Router.Get<Item>(CacheName).GetAsync(keys, operation.Token).AsTask();
        await entered.Task.WaitAsync(Ct);
        await operation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => batch);
        node.IsLocal("key").Should().BeFalse();
        source.PointReads.Should().Be(0);
    }

    [Fact]
    public async Task An_invalidation_during_batch_generation_prevents_recreating_the_key()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        KeyValuePair<CacheKey, int>[] entries = [new("key", 1)];
        var generated = new Item("generated before the invalidation");

        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (_, token) =>
            {
                (await node.Cache.RemoveAsync("key", token)).Should().Be(WriteOutcome.Committed);
                return [KeyValuePair.Create<int, Item?>(1, generated)];
            },
            Ct);

        result[0].Value.Should().Be(generated);
        source.Rows.Should().BeEmpty();
        source.PointReads.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_expired_fill_can_return_a_same_router_winner_without_dispatching(bool batch)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var winner = new Item("winner");
        var expiry = Clock.GetUtcNow().AddSeconds(1);
        var generated = new Item("expired candidate");

        async Task<Item?> GenerateAsync(CancellationToken token)
        {
            (await node.Cache.SetAsync("key", winner, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
            Clock.Advance(TimeSpan.FromSeconds(1));
            return generated;
        }

        Item? value;
        if (batch)
        {
            KeyValuePair<CacheKey, int>[] entries = [new("key", 1)];
            var values = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
                entries,
                async (_, token) => [new(1, await GenerateAsync(token))],
                expiry,
                Ct);
            value = values[0].Value;
        }
        else
        {
            value = await node.Cache.GetOrAddAsync("key", GenerateAsync, CacheExpiry.At(expiry), Ct);
        }

        value.Should().Be(winner);
        source.Rows["foreign/key"].Read.Value.Should().Be(winner);
        Bus.Published.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_winner_cannot_hydrate_the_local_tier_in_bypass(bool batch)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        await node.Router.EnterBypassAsync(Ct);
        var winner = new Item("winner");

        Item? Generate()
        {
            source.Put("key", winner);
            return new Item("candidate");
        }

        Item? value;
        if (batch)
        {
            KeyValuePair<CacheKey, int>[] entries = [new("key", 1)];
            var values = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
                entries,
                (_, _) => Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, Generate())]),
                Ct);
            value = values[0].Value;
        }
        else
        {
            value = await node.Cache.GetOrAddAsync("key", _ => Task.FromResult(Generate()), cancellationToken: Ct);
        }

        value.Should().Be(winner);
        node.IsLocal("key").Should().BeFalse();
    }

    [Fact]
    public async Task An_unavailable_source_read_runs_the_factory_in_point_and_batch_get_or_add()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary: false);
        source.ReadFailures["point"] = SourceRead<Item>.Unavailable;
        source.ReadFailures["batch"] = SourceRead<Item>.Unavailable;
        var generated = new Item("candidate");
        KeyValuePair<CacheKey, int>[] entries = [new("batch", 1)];

        var point = await node.Cache.GetOrAddAsync("point", _ => Task.FromResult<Item?>(generated), cancellationToken: Ct);
        var batch = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            (states, _) =>
            {
                states.Should().Equal(1);
                return Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, generated)]);
            },
            Ct);

        point.Should().Be(generated);
        batch[0].Value.Should().Be(point);
        source.Rows["foreign/batch"].Read.Value.Should().Be(generated);
    }

    [Fact]
    public async Task An_unavailable_guarded_reread_returns_the_candidate_and_preserves_other_fills()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var winner = new Item("same-router winner");
        var candidate = new Item("candidate");
        var independent = new Item("independent fill");
        KeyValuePair<CacheKey, int>[] entries = [new("contested", 1), new("independent", 2)];
        var result = await node.Router.Get<Item>(CacheName).GetOrAddAsync(
            entries,
            async (_, token) =>
            {
                (await node.Cache.SetAsync("contested", winner, cancellationToken: token)).Should().Be(WriteOutcome.Committed);
                source.ReadFailures["contested"] = SourceRead<Item>.Unavailable;
                return [new(1, candidate), new(2, independent)];
            },
            Ct);

        result.Select(pair => pair.Value).Should().Equal(candidate, independent);
        source.Rows["foreign/contested"].Read.Value.Should().Be(winner);
        source.Rows["foreign/independent"].Read.Value.Should().Be(independent);
    }

    [Fact]
    public async Task Refresh_refuses_expired_rows_and_checks_the_snapshot_against_a_replacement()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var cache = node.Router.Get<Item>(CacheName);
        var now = Clock.GetUtcNow();
        var requested = now.AddMinutes(3);
        source.Put("expired", new Item("retained"), new(now, requested));
        (await cache.RefreshAsync("expired", requested, Ct)).Should().BeFalse();
        source.Rows["foreign/expired"].Validity!.FreshUntil.Should().Be(now);
        source.Put("race", new Item("original"), new(now.AddMinutes(1), requested));
        var replacement = new Item("replacement");
        source.BeforeRefreshWrite = () => source.Put("race", replacement, new(now.AddMinutes(2), requested));

        (await cache.RefreshAsync("race", requested, Ct)).Should().BeFalse();
        source.Rows["foreign/race"].Read.Value.Should().Be(replacement);
        source.Rows["foreign/race"].Validity!.FreshUntil.Should().Be(now.AddMinutes(2));
        Bus.Published.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_interrupted_refresh_is_pending_and_evicts_its_local_copy(bool cancel)
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        source.Put("key", new Item("stored"));
        await node.Cache.TryGetAsync("key", Ct);
        source.BeforeRefreshWrite = () =>
        {
            if (cancel)
            {
                operation.Cancel();
                operation.Token.ThrowIfCancellationRequested();
            }

            throw new TimeoutException();
        };
        var refresh = node.Router.Get<Item>(CacheName).RefreshAsync("key", TimeSpan.FromMinutes(1), operation.Token).AsTask();
        if (cancel)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => refresh);
        }
        else
        {
            (await refresh).Should().BeFalse();
        }

        node.IsLocal("key").Should().BeFalse();
        node.Cache.PendingKeys().Should().ContainSingle().Which.Key.Should().Be("key");
        await node.Time.WaitForDelayAsync(TimeSpan.FromSeconds(30), Ct);
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }
}
