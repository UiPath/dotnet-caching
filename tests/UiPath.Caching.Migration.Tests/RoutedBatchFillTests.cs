namespace UiPath.Caching.Migration.Tests;

/// <summary>A get-or-add for many keys on a route without the library's own batch: one generator call, and each made value is held to the first read of its own key.</summary>
public sealed class RoutedBatchFillTests : RouterTestBase
{
    private static readonly Item Old = new("old");
    private static readonly Item New = new("new");

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_removal_heard_while_a_batch_loads_wins_over_its_value(bool own, bool plainBatch)
    {
        var (node, peer) = (NewNode(), NewNode());
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = plainBatch;

        await LoadAsync(node, Entries("k"), async () => await (own ? node : peer).Cache.RemoveAsync("k", Ct));
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().BeNull();
        node.IsLocal("k").Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_clear_heard_while_a_batch_loads_wins_over_all_its_values(bool own)
    {
        var (node, peer) = (NewNode(), NewNode());

        await LoadAsync(node, Entries("a", "b"), async () => await (own ? node : peer).Cache.ClearAsync(Ct));
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("a").Should().BeNull();
        Stored("b").Should().BeNull();
        node.IsLocal("a").Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_heard_while_a_batch_loads_wins_and_the_other_keys_are_stored(bool own)
    {
        var (node, peer) = (NewNode(), NewNode());

        var loaded = await LoadAsync(node, Entries("a", "b"), async () => await (own ? node : peer).Cache.SetAsync("a", New, default, Ct));

        Values(loaded).Should().Equal(Old, Old);
        Stored("a").Should().Be(New);
        Stored("b").Should().Be(Old);
    }

    [Fact]
    public async Task Each_missing_key_costs_one_read_and_one_store()
    {
        var node = NewNode(localCap: TimeSpan.Zero);
        Put("b", New);

        Values(await LoadAsync(node, Entries("a", "b", "c"))).Should().Equal(Old, New, Old);

        node.LibraryBackend.Log.Should().Equal("read:a", "read:b", "read:c", "set:a", "set:c");
    }

    [Fact]
    public async Task Only_the_keys_no_tier_answers_are_made()
    {
        var node = NewNode();
        Put("local", New);
        await node.Cache.TryGetAsync("local", Ct);
        Put("stored", New);
        var asked = new List<string>();

        var loaded = await LoadAsync(node, Entries("local", "stored", "absent"), asked: asked);

        Values(loaded).Should().Equal(New, New, Old);
        asked.Should().Equal("absent");
        node.LibraryBackend.Log.Should().Equal("read:local", "read:stored", "read:absent", "set:absent");
        node.IsLocal("stored").Should().BeTrue("a hit of a batch fills the local tier, as a single one does");
    }

    // A cached null is the answer for its key, as it is for a call for that key alone.
    [Fact]
    public async Task A_cached_null_is_a_hit_from_the_store_and_from_the_local_tier()
    {
        var node = NewNode(_ => false, cacheNulls: true);
        node.SourceBackend.NullKeys.Add("n");
        var asked = new List<string>();

        for (var i = 0; i < 2; i++)
        {
            Values(await LoadAsync(node, Entries("n"), asked: asked)).Should().Equal([null]);
            node.IsLocal("n").Should().BeTrue();
        }

        asked.Should().BeEmpty();
        node.SourceBackend.Reads.Should().Be(1);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task A_key_that_is_there_twice_is_stored_once_and_both_places_get_that_value(bool sameState, bool local)
    {
        var node = NewNode(localCap: local ? null : TimeSpan.Zero);
        var asked = new List<string>();
        KeyValuePair<CacheKey, string>[] entries = [new("k", "s1"), new("k", sameState ? "s1" : "s2")];

        var loaded = await LoadAsync(node, entries, asked: asked, make: static state => new Item(state));

        asked.Should().Equal("s1", sameState ? "s1" : "s2");
        loaded.Select(static pair => pair.Key).Should().Equal(asked);
        Values(loaded).Should().Equal(new Item("s1"), new Item("s1"));
        Stored("k").Should().Be(new Item("s1"));
        node.LibraryBackend.Log.Should().Equal("read:k", "read:k", "set:k");
    }

    [Fact]
    public async Task The_first_state_of_a_key_that_has_a_value_is_the_one_stored()
    {
        var node = NewNode();
        KeyValuePair<CacheKey, string>[] entries = [new("k", "none"), new("k", "s2"), new("k", "s3")];

        var loaded = await LoadAsync(node, entries, make: static state => state == "none" ? null : new Item(state));

        Values(loaded).Should().Equal(null, new Item("s2"), new Item("s2"));
        Stored("k").Should().Be(new Item("s2"));
    }

    [Fact]
    public async Task A_generator_that_skips_adds_or_repeats_states_stores_only_what_was_asked_for()
    {
        var node = NewNode();

        var loaded = await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            Entries("skipped", "null", "twice"),
            static (_, _) => Task.FromResult<KeyValuePair<string, Item?>[]>([new("null", null), new("twice", Old), new("extra", Old), new("twice", New)]),
            Ct);

        loaded.Select(static pair => pair.Key).Should().Equal("skipped", "null", "twice");
        Values(loaded).Should().Equal(null, null, New);
        node.LibraryBackend.Log.Where(static entry => entry.StartsWith("set:", StringComparison.Ordinal)).Should().Equal("set:twice");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_single_call_for_a_key_of_a_running_batch_and_the_batch_both_get_a_value_and_one_is_stored(bool batchFirst)
    {
        var node = NewNode();
        var (batchMakes, singleMakes) = (Gate(), Gate());
        var batch = LoadAsync(node, Entries("k", "other"), () => batchMakes.Task);
        var single = node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await singleMakes.Task;
                return New;
            },
            default,
            Ct).AsTask();

        (batchFirst ? batchMakes : singleMakes).SetResult();
        await BoundedAsync(batchFirst ? batch : single, "the call whose generator has ended");
        (batchFirst ? singleMakes : batchMakes).SetResult();

        Values(await BoundedAsync(batch, "the batch")).Should().Equal(Old, Old);
        (await BoundedAsync(single, "the single call")).Should().Be(New);
        Stored("k").Should().Be(batchFirst ? Old : New);
        node.Cache.HeldKeys.Should().Be(0);
    }

    [Fact]
    public async Task A_blank_key_is_refused_before_any_read()
    {
        var node = NewNode();

        var refused = () => LoadAsync(node, [new("a", "a"), new(new CacheKey(" ", CacheKeyCasing.Verbatim), "blank")]);

        await refused.Should().ThrowAsync<ArgumentException>();
        node.LibraryBackend.Reads.Should().Be(0);
        node.Cache.HeldKeys.Should().Be(0);
    }

    [Fact]
    public async Task A_lost_store_answers_with_the_value_that_won()
    {
        var node = NewNode();

        var loaded = await LoadAsync(node, Entries("k"), () =>
        {
            Put("k", New);
            return Task.CompletedTask;
        });

        Values(loaded).Should().Equal(New);
        node.IsLocal("k").Should().BeTrue();
    }

    [Fact]
    public async Task Each_key_counts_one_hit_or_one_miss_and_each_missing_one_a_factory_run()
    {
        var node = NewNode();
        Put("stored", New);
        using var meter = new MeterCollector(CacheName);

        await LoadAsync(node, Entries("stored", "a", "null"), make: static state => state == "null" ? null : Old);

        meter.Count(RouterTelemetry.RouterRedisHit).Should().Be(1);
        meter.Count(RouterTelemetry.RouterMiss).Should().Be(2);
        meter.Count(RouterTelemetry.RouterFactoryRuns).Should().Be(2);
    }

    [Fact]
    public async Task A_batch_takes_one_origin_slot_for_its_generator_and_none_when_it_finds_every_key()
    {
        var node = NewNode(localCap: TimeSpan.Zero);
        var (during, storing) = (0, -1);
        node.LibraryBackend.InFlight = _ =>
        {
            storing = node.LibraryBackend.OriginSlots.Held;
            return Task.CompletedTask;
        };

        await LoadAsync(node, Entries("a", "b"), () =>
        {
            during = node.LibraryBackend.OriginSlots.Held;
            return Task.CompletedTask;
        });
        await LoadAsync(node, Entries("a", "b"));

        during.Should().Be(1);
        storing.Should().Be(0, "a made value is stored without a slot");
        node.LibraryBackend.OriginSlots.Should().Be((1, 0));
    }

    // The value goes where the read of its key says, whatever answers by the time it is made.
    [Fact]
    public async Task A_value_goes_to_the_client_its_read_fell_back_to()
    {
        var node = NewNode();
        node.LibraryBackend.ReadOverride = ReadOutcome.Unavailable;

        await LoadAsync(node, Entries("k"), () =>
        {
            node.LibraryBackend.ReadOverride = null;
            return Task.CompletedTask;
        });

        node.SourceBackend.Log.Should().Equal("read:k", "create:k");
        node.LibraryBackend.Log.Should().Equal("read:k");
    }

    [Fact]
    public async Task A_value_made_after_a_read_with_no_answer_is_not_stored()
    {
        var node = NewNode();
        node.LibraryBackend.ReadOverride = node.SourceBackend.ReadOverride = ReadOutcome.Unavailable;

        var loaded = await LoadAsync(node, Entries("k"), () =>
        {
            node.LibraryBackend.ReadOverride = node.SourceBackend.ReadOverride = null;
            return Task.CompletedTask;
        });

        Values(loaded).Should().Equal(Old);
        Stored("k").Should().BeNull();
    }

    [Theory]
    [InlineData("read")]
    [InlineData("generator")]
    [InlineData("store")]
    [InlineData("cancelled read")]
    [InlineData("cancelled generator")]
    [InlineData("cancelled store")]
    public async Task A_batch_that_fails_lets_go_of_every_key_and_of_the_router(string step)
    {
        var node = NewNode(localCap: TimeSpan.Zero);
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var held = 0;
        Task Fail(string at)
        {
            if (step.EndsWith(at, StringComparison.Ordinal))
            {
                if (step.StartsWith("cancelled", StringComparison.Ordinal))
                {
                    caller.Cancel();
                    caller.Token.ThrowIfCancellationRequested();
                }

                throw new NotSupportedException(at);
            }

            return Task.CompletedTask;
        }

        node.LibraryBackend.AfterRead = () => Fail("read");
        node.LibraryBackend.InFlight = _ => Fail("store");

        var failed = () => LoadAsync(
            node,
            Entries("a", "b", "a"),
            () =>
            {
                held = node.Cache.HeldKeys;
                return Fail("generator");
            },
            token: caller.Token);

        if (step.StartsWith("cancelled", StringComparison.Ordinal))
        {
            await failed.Should().ThrowAsync<OperationCanceledException>();
        }
        else
        {
            await failed.Should().ThrowAsync<NotSupportedException>();
        }

        held.Should().Be(step.EndsWith("read", StringComparison.Ordinal) ? 0 : 2);
        node.Cache.HeldKeys.Should().Be(0);
        await node.StopAsync();
        node.Core.OperationsDrained.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task A_stop_waits_for_a_batch_whose_generator_runs_and_its_values_are_stored()
    {
        var node = NewNode(localCap: TimeSpan.Zero);
        var made = Gate();
        var batch = LoadAsync(node, Entries("a", "b"), () => made.Task);

        var stop = node.StartStop(Ct);
        await node.Time.WaitForTimerWhileRunningAsync(TimeSpan.FromSeconds(5), stop, Ct);
        stop.IsCompleted.Should().BeFalse("the batch is one call from its first read to its last store");
        made.SetResult();

        Values(await batch).Should().Equal(Old, Old);
        await stop;
        Stored("a").Should().Be(Old);
        Stored("b").Should().Be(Old);
    }

    private static KeyValuePair<CacheKey, string>[] Entries(params string[] keys) => [.. keys.Select(static key => new KeyValuePair<CacheKey, string>(new CacheKey(key), key))];

    private static IEnumerable<Item?> Values(KeyValuePair<string, Item?>[] loaded) => loaded.Select(static pair => pair.Value);

    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The batch, whose generator first runs <paramref name="during"/> and then makes the old value for each state, or what <paramref name="make"/> gives.</summary>
    private static async Task<KeyValuePair<string, Item?>[]> LoadAsync(TestNode node, KeyValuePair<CacheKey, string>[] entries, Func<Task>? during = null, List<string>? asked = null, Func<string, Item?>? make = null, CancellationToken? token = null) =>
        await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            entries,
            async (states, _) =>
            {
                asked?.AddRange(states);
                await (during?.Invoke() ?? Task.CompletedTask);
                return [.. states.Select(state => new KeyValuePair<string, Item?>(state, make is null ? Old : make(state)))];
            },
            token ?? Ct);

    private Item? Stored(string key)
    {
        lock (Store)
        {
            return Store.GetValueOrDefault(key);
        }
    }

    private void Put(string key, Item value)
    {
        lock (Store)
        {
            Store[key] = value;
        }
    }
}
