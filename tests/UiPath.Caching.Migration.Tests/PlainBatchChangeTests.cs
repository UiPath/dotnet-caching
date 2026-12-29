namespace UiPath.Caching.Migration.Tests;

/// <summary>A get-or-add for many keys through the library's own batch: a value whose key changed while the generator ran is left out of the store, and the caller still gets it.</summary>
public sealed class PlainBatchChangeTests : RouterTestBase
{
    private static readonly Item Old = new("old");
    private static readonly Item New = new("new");

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_removal_in_the_generator_keeps_its_value_out_of_the_store(bool topics)
    {
        var node = NewBatchNode(topics);

        var loaded = await LoadAsync(node, Entries("a", "b"), () => RemoveAsync(node, "a"));

        Stored("a").Should().BeNull();
        Stored("b").Should().Be(Old);
        Values(loaded).Should().Equal(Old, Old);
        node.LibraryBackend.BatchStores.Should().Equal("b");
        node.LibraryBackend.BatchCalls.Should().Equal("getoradd");
        await BoundedAsync(node.Core.DrainAsync(), "the undo");
        node.LibraryBackend.Removes.Should().Be(1, "a value that was never stored is not taken back");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_in_the_generator_wins_over_the_made_value(bool topics)
    {
        var node = NewBatchNode(topics);

        var loaded = await LoadAsync(node, Entries("a", "b"), async () => await node.Cache.SetAsync("a", New, default, Ct));
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        Stored("a").Should().Be(New);
        Stored("b").Should().Be(Old);
        Values(loaded).Should().Equal(Old, Old);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_removal_between_the_generator_and_the_end_of_the_store_takes_the_value_back(bool topics)
    {
        using var metrics = new MeterCollector(CacheName);
        var node = NewBatchNode(topics);
        BeforeStore(node, () => RemoveAsync(node, "a"));

        await LoadAsync(node, Entries("a", "b"));
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        node.LibraryBackend.BatchStores.Should().Equal("a", "b");
        Stored("a").Should().BeNull();
        Stored("b").Should().Be(Old);
        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Undone).Should().Be(1);
        metrics.Count(RouterTelemetry.RouterPublishFailed).Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_by_the_node_after_the_store_stays_without_a_topic_provider_too(bool many)
    {
        var node = NewBatchNode(topics: false);
        await LoadAsync(node, Entries("a"));

        if (many)
        {
            await ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), New)], Ct);
        }
        else
        {
            await node.Cache.SetAsync("a", New, default, Ct);
        }

        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        Stored("a").Should().Be(New);
        node.LibraryBackend.Removes.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peers_change_heard_in_the_generator_keeps_the_value_out_of_the_store(bool writes)
    {
        var node = NewBatchNode();
        var peer = NewNode();

        var loaded = await LoadAsync(node, Entries("a", "b"), async () =>
        {
            if (writes)
            {
                await peer.Cache.SetAsync("a", New, default, Ct);
            }
            else
            {
                await peer.Cache.RemoveAsync("a", Ct);
            }
        });
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        node.LibraryBackend.BatchStores.Should().Equal("b");
        node.LibraryBackend.Removes.Should().Be(0);
        Stored("a").Should().Be(writes ? New : null);
        Values(loaded).Should().Equal(Old, Old);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Events_that_were_missed_or_a_clear_in_the_generator_keep_every_value_out_of_the_store(bool clears)
    {
        var node = NewBatchNode();

        var loaded = await LoadAsync(node, Entries("a", "b"), async () =>
        {
            if (clears)
            {
                await node.Cache.ClearAsync(Ct);
            }
            else
            {
                Bus.Gap(node.Source, MissedEventsReason.SubscriptionGap);
            }
        });

        node.LibraryBackend.BatchStores.Should().BeEmpty();
        Values(loaded).Should().Equal(Old, Old);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_null_of_a_removed_key_is_not_stored(bool cacheNulls)
    {
        var node = NewBatchNode();
        node.LibraryBackend.StoresNull = node.Cache.CacheNullValues = cacheNulls;

        var loaded = await LoadAsync(node, Entries("a", "b", "c"), () => RemoveAsync(node, "a"), static state => state == "c" ? Old : null);

        Values(loaded).Should().Equal(null, null, Old);
        node.LibraryBackend.BatchStores.Should().Equal(cacheNulls ? ["b", "c"] : ["c"]);
    }

    [Fact]
    public async Task A_state_the_generator_did_not_answer_stays_without_a_value()
    {
        var node = NewBatchNode();

        var loaded = await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            Entries("a", "b", "c"),
            async (_, _) =>
            {
                await RemoveAsync(node, "a");
                return [new("b", Old)];
            },
            Ct);

        Values(loaded).Should().Equal(null, Old, null);
        node.LibraryBackend.BatchStores.Should().Equal("b");
    }

    [Fact]
    public async Task The_first_of_two_answers_for_a_removed_key_is_the_callers_and_none_is_stored()
    {
        var node = NewBatchNode();

        var loaded = await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            Entries("a", "b"),
            async (_, _) =>
            {
                await RemoveAsync(node, "a");
                return [new("a", Old), new("b", Old), new("a", New)];
            },
            Ct);

        Values(loaded).Should().Equal(Old, Old);
        node.LibraryBackend.BatchStores.Should().Equal("b");
    }

    [Fact]
    public async Task A_removed_key_that_is_there_twice_answers_both_places_and_leaves_the_others_alone()
    {
        var node = NewBatchNode();
        KeyValuePair<CacheKey, string>[] entries = [new("a", "s1"), new("a", "s2"), new("b", "s3")];

        var loaded = await LoadAsync(node, entries, () => RemoveAsync(node, "a"), static state => new Item(state));

        Values(loaded).Should().Equal(new Item("s1"), new Item("s1"), new Item("s3"));
        node.LibraryBackend.BatchStores.Should().Equal("b");
    }

    [Fact]
    public async Task A_hit_that_is_removed_in_the_generator_keeps_the_value_that_was_read()
    {
        var node = NewBatchNode();
        Store["hit"] = New;

        var loaded = await LoadAsync(node, Entries("hit", "a"), () => RemoveAsync(node, "hit"));

        Values(loaded).Should().Equal(New, Old);
        node.LibraryBackend.BatchStores.Should().Equal("a");
        Stored("hit").Should().BeNull();
    }

    [Fact]
    public async Task A_batch_that_fails_before_its_generator_gives_its_own_error()
    {
        var node = NewBatchNode();
        node.LibraryBackend.BatchFails = new OperationCanceledException("the read ended");

        var load = () => LoadAsync(node, Entries("a", "b"));

        (await load.Should().ThrowAsync<OperationCanceledException>()).WithMessage("the read ended");
        node.LibraryBackend.BatchStores.Should().BeEmpty();
    }

    // A state that is there twice belongs to its first key, so "y" is loaded for its second place.
    [Theory]
    [InlineData(0, false)]
    [InlineData(20, false)]
    [InlineData(70, false)]
    [InlineData(0, true)]
    [InlineData(20, true)]
    [InlineData(70, true)]
    [InlineData(RecentFills.Capacity + 100, true)]
    public async Task Only_the_removed_key_is_left_out_of_a_batch_of_any_size(int others, bool late)
    {
        var node = NewBatchNode();
        KeyValuePair<CacheKey, string>[] entries =
        [
            new("x", "same"),
            new("y", "same"),
            new("y", "own"),
            .. Enumerable.Range(0, others).Select(static i => new KeyValuePair<CacheKey, string>(new CacheKey($"k{i}"), $"s{i}")),
        ];
        if (late)
        {
            BeforeStore(node, () => RemoveAsync(node, "y"));
        }

        var loaded = await LoadAsync(node, entries, late ? null : () => RemoveAsync(node, "y"), static state => new Item(state));
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        Stored("y").Should().BeNull();
        Stored("x").Should().Be(new Item("same"));
        node.LibraryBackend.BatchStores.Should().HaveCount(others + (late ? 2 : 1));
        Store.Should().HaveCount(others + 1);
        loaded.Should().OnlyContain(static pair => pair.Value == new Item(pair.Key));
    }

    [Theory]
    [InlineData("01", 0)]
    [InlineData("1", 0)]
    [InlineData("01", 70)]
    [InlineData("1", 70)]
    public async Task Two_keys_of_one_Redis_key_both_get_the_value_that_a_removal_of_either_keeps_out(string removed, int others)
    {
        var node = NewBatchNode();
        node.LibraryBackend.BatchRedisKey = static key => key.TrimStart('0');

        var loaded = await LoadAsync(node, SharedKeyEntries(others), () => RemoveAsync(node, removed), static state => new Item(state));

        Values(loaded).Take(3).Should().Equal(new Item("same"), new Item("first"), new Item("first"));
        node.LibraryBackend.BatchStores.Should().HaveCount(others + 1).And.NotContain("1");
        Stored("x").Should().Be(new Item("same"));
    }

    [Theory]
    [InlineData("01", 0)]
    [InlineData("1", 0)]
    [InlineData("01", 70)]
    [InlineData("1", 70)]
    public async Task A_late_removal_of_either_key_of_one_Redis_key_takes_the_value_back(string removed, int others)
    {
        var node = NewBatchNode();
        node.LibraryBackend.BatchRedisKey = static key => key.TrimStart('0');
        BeforeStore(node, () => RemoveAsync(node, removed));

        await LoadAsync(node, SharedKeyEntries(others));
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        node.LibraryBackend.Log.Should().Equal($"remove:{removed}", "remove:01");
    }

    [Fact]
    public async Task An_answer_for_a_state_that_the_generator_wrote_into_its_input_is_passed_over()
    {
        var node = NewBatchNode();

        var loaded = await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            Entries("a", "b"),
            async (states, _) =>
            {
                await RemoveAsync(node, "a");
                states[1] = "nobody";
                return [new("a", Old), new("nobody", New)];
            },
            Ct);

        Values(loaded).Should().Equal(Old, null);
        node.LibraryBackend.BatchStores.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_missing_generator_is_refused_for_hits_too(bool topics)
    {
        var node = NewBatchNode(topics);
        Store["hit"] = New;

        foreach (var key in new[] { "hit", "miss" })
        {
            var load = async () => await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(Entries(key), null!, Ct);
            await load.Should().ThrowAsync<ArgumentNullException>().WithParameterName("generator");
        }

        node.LibraryBackend.BatchCalls.Should().BeEmpty();
    }

    // Nothing can load the value again, so the cache keeps what it has.
    [Fact]
    public async Task A_cache_with_no_origin_stores_its_batch_whatever_happened_to_the_key()
    {
        var node = NewNode(library: new FakeBackend(Store, Clock) { NoOrigin = true, UsesPlainBatch = true, StoresBatchLoads = true });

        await LoadAsync(node, Entries("a", "b"), () => RemoveAsync(node, "a"));
        await BoundedAsync(node.Core.DrainAsync(), "the undo");

        Stored("a").Should().Be(Old);
        Stored("b").Should().Be(Old);
    }

    private static KeyValuePair<CacheKey, string>[] Entries(params string[] keys) => [.. keys.Select(static key => new KeyValuePair<CacheKey, string>(new CacheKey(key), key))];

    /// <summary>"01" and "1" are one Redis key, and the first place of "01" repeats the state of "x".</summary>
    private static KeyValuePair<CacheKey, string>[] SharedKeyEntries(int others) =>
    [
        new("x", "same"),
        new("01", "same"),
        new("01", "first"),
        new("1", "second"),
        .. Enumerable.Range(0, others).Select(static i => new KeyValuePair<CacheKey, string>(new CacheKey($"k{i}"), $"s{i}")),
    ];

    private static IEnumerable<Item?> Values(KeyValuePair<string, Item?>[] loaded) => loaded.Select(static pair => pair.Value);

    private static Task<WriteOutcome> RemoveAsync(TestNode node, string key) => node.Cache.RemoveAsync(key, Ct).AsTask();

    private static Task<KeyValuePair<string, Item?>[]> LoadAsync(TestNode node, KeyValuePair<CacheKey, string>[] entries, Func<Task>? during = null, Func<string, Item?>? make = null) =>
        ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            entries,
            async (states, _) =>
            {
                await (during?.Invoke() ?? Task.CompletedTask);
                return [.. states.Select(state => new KeyValuePair<string, Item?>(state, make is null ? Old : make(state)))];
            },
            Ct).AsTask();

    /// <summary>Runs the change once, after the generator has returned and before the batch stores.</summary>
    private static void BeforeStore(TestNode node, Func<Task> change) =>
        node.LibraryBackend.InFlight = _ =>
        {
            node.LibraryBackend.InFlight = null;
            return change();
        };

    private TestNode NewBatchNode(bool topics = true)
    {
        Bus.Off = !topics;
        var node = NewNode();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;
        return node;
    }

    private Item? Stored(string key)
    {
        lock (Store)
        {
            return Store.GetValueOrDefault(key);
        }
    }
}
