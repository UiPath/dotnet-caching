namespace UiPath.Caching.Migration.Tests;

/// <summary>A batch read on the source path of a plain source that reads many keys in one call.</summary>
public sealed class SourceBatchReadTests : RouterTestBase
{
    private readonly FakeBackend _backend;
    private readonly BatchSource _source;

    public SourceBatchReadTests()
    {
        _backend = new FakeBackend(Store, Clock);
        _source = new BatchSource(_backend);
    }

    [Fact]
    public async Task A_batch_read_sends_one_call_for_all_its_keys()
    {
        Store["a"] = new Item("1");
        Store["b"] = new Item("2");
        Store["c"] = new Item("3");
        var node = Open(_source);

        (await ReadAsync(node, "a", "b", "c")).Should().Equal(new Item("1"), new Item("2"), new Item("3"));

        _source.Batches.Should().ContainSingle().Which.Should().Equal("a", "b", "c");
        _source.SingleReads.Should().BeEmpty();
        (node.IsLocal("a"), node.IsLocal("b"), node.IsLocal("c")).Should().Be((true, true, true));
    }

    [Fact]
    public async Task The_answers_keep_the_order_of_the_keys_with_a_missing_and_a_repeated_key()
    {
        Store["a"] = new Item("1");
        Store["b"] = new Item("2");
        var node = Open(_source);
        CacheKey[] keys = ["b", "missing", "a", "b"];

        var read = await node.Router.Get<Item>(CacheName).GetAsync(keys, Ct);

        read.Select(pair => pair.Key).Should().Equal(keys);
        read.Select(pair => pair.Value).Should().Equal(new Item("2"), null, new Item("1"), new Item("2"));
        _source.Batches.Should().ContainSingle().Which.Should().Equal("b", "missing", "a", "b");
        _source.SingleReads.Should().BeEmpty();
    }

    [Fact]
    public async Task A_key_with_a_local_copy_is_not_requested()
    {
        Store["local"] = new Item("kept");
        Store["remote"] = new Item("read");
        var node = Open(_source);
        await node.Cache.TryGetAsync("local", Ct);
        Store["local"] = new Item("changed unseen");

        (await ReadAsync(node, "local", "remote")).Should().Equal(new Item("kept"), new Item("read"));
        (await ReadAsync(node, "local", "remote")).Should().Equal(new Item("kept"), new Item("read"));

        _source.Batches.Should().ContainSingle("the second batch finds every key in the local tier").Which.Should().Equal("remote");
        _source.SingleReads.Should().Equal("local");
    }

    [Fact]
    public async Task A_key_with_a_pending_removal_answers_as_a_single_read_and_leaves_no_local_copy()
    {
        Store["k"] = new Item("v");
        Store["other"] = new Item("w");
        var node = Open(_source);
        await node.Cache.TryGetAsync("k", Ct);
        _backend.WriteOutcome = WriteOutcome.Unknown;
        await node.Cache.RemoveAsync("k", Ct);
        node.Cache.PendingKeyCount.Should().Be(1);

        var single = await node.Cache.TryGetAsync("k", Ct);
        node.IsLocal("k").Should().BeFalse();
        var batch = await ReadAsync(node, "k", "other");

        batch.Should().Equal(single, new Item("w"));
        _source.Batches.Should().ContainSingle().Which.Should().Equal("k", "other");
        node.IsLocal("k").Should().BeFalse();
        node.IsLocal("other").Should().BeTrue();
    }

    [Theory]
    [InlineData("remove")]
    [InlineData("write")]
    [InlineData("peer")]
    [InlineData("clear")]
    public async Task A_change_during_the_batch_leaves_no_older_local_copy(string change)
    {
        Store["k"] = new Item("old");
        var node = Open(_source);
        _source.BeforeReply = async token =>
        {
            switch (change)
            {
                case "remove":
                    await node.Cache.RemoveAsync("k", token);
                    break;
                case "write":
                    await node.Cache.SetAsync("k", new Item("new"), default, token);
                    break;
                case "peer":
                    node.Cache.EvictLocal("k");
                    break;
                default:
                    node.Cache.ResetLocal();
                    break;
            }
        };

        await ReadAsync(node, "k");

        _source.Batches.Should().ContainSingle();
        node.IsLocal("k").Should().BeFalse();
    }

    [Theory]
    [InlineData("throw")]
    [InlineData("cancel")]
    [InlineData("null")]
    [InlineData("short")]
    [InlineData("long")]
    public async Task A_batch_without_a_full_reply_falls_back_to_one_read_per_missed_key(string failure)
    {
        Store["local"] = new Item("kept");
        Store["a"] = new Item("1");
        var node = Open(_source);
        await node.Cache.TryGetAsync("local", Ct);
        using var meter = new MeterCollector(CacheName);
        _source.Reply = reads => failure switch
        {
            "throw" => throw new TimeoutException("source down"),
            "cancel" => throw new OperationCanceledException("not the caller"),
            "null" => null,
            "short" => reads[..^1],
            _ => [.. reads, SourceRead<Item>.Absent],
        };

        (await ReadAsync(node, "local", "a", "missing")).Should().Equal(new Item("kept"), new Item("1"), null);

        _source.Batches.Should().ContainSingle().Which.Should().Equal("a", "missing");
        _source.SingleReads.Should().Equal("local", "a", "missing");
        await ReadAsync(node, "missing");
        _source.Batches.Should().HaveCount(failure == "null" ? 1 : 2, "only a null reply says that the source has no batch");
        _source.SingleReads.Should().Equal("local", "a", "missing", "missing");
        meter.Summary().Should().Equal(
            "uipath.caching.router.local_hit group=g,path=source,path_reason=flag",
            "uipath.caching.router.miss group=g,path=source,path_reason=flag",
            "uipath.caching.router.miss group=g,path=source,path_reason=flag",
            "uipath.caching.router.redis_hit group=g,path=source,path_reason=flag");
    }

    [Fact]
    public async Task A_batch_that_runs_out_of_memory_reaches_the_caller_and_starts_no_single_read()
    {
        var node = Open(_source);
        _source.Reply = _ => throw new OutOfMemoryException();

        await Assert.ThrowsAsync<OutOfMemoryException>(async () => await ReadAsync(node, "a", "b"));

        _source.SingleReads.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unreadable_value_is_a_miss_for_its_own_key_only()
    {
        Store["a"] = new Item("1");
        Store["b"] = new Item("2");
        _source.Answers["bad"] = SourceRead<Item>.Unreadable;
        var node = Open(_source);
        using var meter = new MeterCollector(CacheName);

        (await ReadAsync(node, "a", "bad", "b")).Should().Equal(new Item("1"), null, new Item("2"));

        _source.Batches.Should().ContainSingle();
        _source.SingleReads.Should().BeEmpty();
        node.LibraryBackend.Log.Should().Equal("read:bad");
        meter.Count(RouterTelemetry.RouterUnreadable).Should().Be(1);
        meter.Count(RouterTelemetry.RouterMiss).Should().Be(1);
        meter.Count(RouterTelemetry.RouterRedisHit).Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cancelled_token_ends_the_call_as_cancelled(bool answers)
    {
        Store["k"] = new Item("v");
        var node = Open(_source);
        using var before = new CancellationTokenSource();
        await before.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await ReadAsync(node, before.Token, "k"));
        node.IsLocal("k").Should().BeFalse();
        _source.Batches.Clear();

        using var during = new CancellationTokenSource();
        _source.BeforeReply = async token =>
        {
            await during.CancelAsync();
            if (!answers)
            {
                token.ThrowIfCancellationRequested();
            }
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await ReadAsync(node, during.Token, "k"));

        _source.Batches.Should().ContainSingle();
        _source.SingleReads.Should().BeEmpty();
        node.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_source_with_no_batch_is_asked_once_and_reads_each_key_by_itself()
    {
        Store["a"] = new Item("1");
        Store["b"] = new Item("2");
        _source.Reply = _ => null;
        var asked = Open(_source);
        (await ReadAsync(asked, "a", "missing", "b", "a")).Should().Equal(new Item("1"), null, new Item("2"), new Item("1"));
        _source.Batches.Should().ContainSingle();
        _source.SingleReads.Should().Equal("a", "missing", "b");

        await ReadAsync(asked, "a", "missing");
        _source.Batches.Should().ContainSingle();
        _source.SingleReads.Should().Equal("a", "missing", "b", "missing");
    }

    [Fact]
    public async Task A_source_that_does_not_override_the_batch_answers_and_counts_as_single_reads()
    {
        Store["a"] = new Item("1");
        Store["b"] = new Item("2");
        var node = Open(_backend);
        await node.Cache.TryGetAsync("b", Ct);
        using var meter = new MeterCollector(CacheName);
        string[] keys = ["a", "missing", "b", "a"];

        (await ReadAsync(node, keys)).Should().Equal(new Item("1"), null, new Item("2"), new Item("1"));
        var first = meter.Summary();

        _backend.Log.Should().Equal("read:b", "read:a", "read:missing");
        node.Cache.ResetLocal();
        await node.Cache.TryGetAsync("b", Ct);
        using var single = new MeterCollector(CacheName);
        foreach (var key in keys)
        {
            await node.Cache.TryGetAsync(key, Ct);
        }

        first.Should().Equal(single.Summary());
    }

    [Fact]
    public async Task A_cancelled_read_of_a_source_that_overrides_no_batch_is_left_to_the_source()
    {
        Store["k"] = new Item("v");
        var node = Open(_backend);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        (await ReadAsync(node, cancelled.Token, "k")).Should().Equal(new Item("v"));
    }

    [Fact]
    public async Task A_substitute_with_no_batch_set_up_answers_through_its_single_reads()
    {
        var source = Substitute.For<ISourceCache<string>>();
#pragma warning disable CA2012 // Returns configures the substitute's call. The placeholder ValueTask is never consumed.
        source.GetAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(call => new ValueTask<SourceRead<string>>(SourceRead<string>.Found($"value of {call.Arg<string>()}")));
#pragma warning restore CA2012
        var node = Open(_source);
        var origin = new Uri("urn:substitute");
        var registration = new RouterCacheRegistration<string> { Name = $"{CacheName}s", Group = "g", Source = source, RedisKey = key => key, LocalCap = TimeSpan.FromMinutes(1) };
        using var routed = new RoutedCache<string>(node.Core, registration, UnavailablePathClient<string>.Instance, Bus.For(origin), new CacheEventFactory(Options.Create(new CacheOptions { SourceUri = origin })), origin);
        ICache<string> cache = routed;
        CacheKey[] first = ["a", "b"];
        CacheKey[] second = ["a", "c"];

        (await cache.GetAsync(first, Ct)).Select(pair => pair.Value).Should().Equal("value of a", "value of b");
        (await cache.GetAsync(second, Ct)).Select(pair => pair.Value).Should().Equal("value of a", "value of c");

        source.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(source.GetAsync)).Should().Be(3);
    }

    [Fact]
    public async Task An_in_place_source_keeps_its_own_batch()
    {
        var source = new BothSource();
        var node = Open(source);

        (await ReadAsync(node, "a", "b")).Should().Equal(new Item("in place a"), new Item("in place b"));

        source.InPlaceBatches.Should().Be(1);
    }

    [Fact]
    public async Task The_library_path_does_not_use_the_batch_of_the_source()
    {
        Store["a"] = new Item("1");
        var node = Open(_source, useLibrary: true);

        (await ReadAsync(node, "a", "missing")).Should().Equal(new Item("1"), null);

        _source.Batches.Should().BeEmpty();
        node.LibraryBackend.Reads.Should().Be(2);
    }

    [Theory]
    [InlineData("local hit")]
    [InlineData("local null")]
    [InlineData("source hit")]
    [InlineData("source hit without a local cap")]
    [InlineData("absent")]
    [InlineData("null")]
    [InlineData("cached null")]
    [InlineData("unreadable")]
    [InlineData("unreadable, library hit")]
    [InlineData("unreadable on both")]
    [InlineData("unreadable, library down")]
    [InlineData("unreadable, library faulted")]
    [InlineData("unavailable")]
    [InlineData("pending removal")]
    [InlineData("bypass")]
    [InlineData("bypass, unreadable")]
    [InlineData("predicate error")]
    [InlineData("held")]
    [InlineData("stopped")]
    public async Task A_batch_of_one_key_matches_the_single_read(string state)
    {
        var single = await ObserveAsync(state, "single", async node => await node.Cache.TryGetAsync("k", Ct));
        var batch = await ObserveAsync(state, "batch", async node => (await ReadAsync(node, "k"))[0]);

        batch.Value.Should().Be(single.Value);
        batch.Local.Should().Be(single.Local);
        batch.Deadline.Should().Be(single.Deadline);
        batch.Library.Should().Be(single.Library);
        batch.Counters.Should().Equal(single.Counters);
        (single.Batches, batch.SingleReads).Should().Be((0, 0));
        batch.Batches.Should().Be(single.SingleReads, "the batch asks the source when the single read does");
    }

    private static ValueTask<Item?[]> ReadAsync(TestNode node, params string[] keys) => ReadAsync(node, Ct, keys);

    private static async ValueTask<Item?[]> ReadAsync(TestNode node, CancellationToken token, params string[] keys) =>
        [.. (await node.Router.Get<Item>(node.CacheName).GetAsync([.. keys.Select(key => new CacheKey(key))], token)).Select(pair => pair.Value)];

    private static void Script(string state, BatchSource source, TestNode node)
    {
        switch (state)
        {
            case "local null" or "null" or "cached null":
                source.Answers["k"] = new SourceRead<Item>(ReadOutcome.Found, null);
                break;
            case "unavailable":
                source.Answers["k"] = SourceRead<Item>.Unavailable;
                break;
            case "unreadable" or "unreadable, library hit" or "bypass, unreadable":
                source.Answers["k"] = SourceRead<Item>.Unreadable;
                break;
            case "unreadable on both":
                source.Answers["k"] = SourceRead<Item>.Unreadable;
                node.LibraryBackend.ReadOverride = ReadOutcome.Unreadable;
                break;
            case "unreadable, library down":
                source.Answers["k"] = SourceRead<Item>.Unreadable;
                node.LibraryBackend.ReadOverride = ReadOutcome.Unavailable;
                break;
            case "unreadable, library faulted":
                source.Answers["k"] = SourceRead<Item>.Unreadable;
                node.LibraryBackend.AfterRead = () => throw new InvalidOperationException("library fault");
                break;
        }
    }

    private static async Task PrepareAsync(string state, TestNode node, FakeBackend backend)
    {
        switch (state)
        {
            case "local hit" or "local null":
                await node.Cache.TryGetAsync("k", Ct);
                break;
            case "pending removal":
                backend.WriteOutcome = WriteOutcome.Unknown;
                await node.Cache.RemoveAsync("k", Ct);
                break;
            case "stopped":
                await node.StopAsync();
                break;
        }
    }

    private async Task<Observed> ObserveAsync(string state, string role, Func<TestNode, Task<Item?>> read)
    {
        var name = $"{role}{Guid.NewGuid():N}"[..14];
        var store = new Dictionary<string, Item>();
        if (state is not ("absent" or "unreadable"))
        {
            store["k"] = new Item("v");
        }

        var backend = new FakeBackend(store, Clock);
        var source = new BatchSource(backend);
        var node = Own(TestNode.Create(
            Bus,
            Clock,
            store,
            name,
            useLibrary: _ => state == "predicate error" ? throw new InvalidOperationException("setting down") : false,
            localCap: state == "source hit without a local cap" ? TimeSpan.Zero : null,
            bypass: state.StartsWith("bypass", StringComparison.Ordinal) ? TestFlag.On : null,
            cacheNulls: state is "local null" or "cached null",
            cutoverWhen: state == "held" ? _ => false : null,
            cutoverStore: state == "held" ? new FakeCutoverStore() : null,
            sourceAdapter: source));
        Script(state, source, node);
        await PrepareAsync(state, node, backend);
        var (asked, sent, fromLibrary) = (source.SingleReads.Count, source.Batches.Count, node.LibraryBackend.Reads);
        using var meter = new MeterCollector(name);

        var value = await read(node);

        object? local = null;
        DateTimeOffset deadline = default;
        if (state != "stopped")
        {
            node.Core.Tier.TryGet(new LocalKey(name, "k"), node.Cache.Epoch, out local, out deadline);
        }

        return new Observed(value, local, deadline, node.LibraryBackend.Reads - fromLibrary, source.SingleReads.Count - asked, source.Batches.Count - sent, meter.Summary());
    }

    private TestNode Open(ISourceCache<Item> source, bool useLibrary = false) =>
        Own(TestNode.Create(Bus, Clock, Store, CacheName, useLibrary: _ => useLibrary, sourceAdapter: source));

    private sealed record Observed(Item? Value, object? Local, DateTimeOffset Deadline, int Library, int SingleReads, int Batches, IReadOnlyList<string> Counters);

    /// <summary>An in-place source that also overrides the batch of a plain one, which must never be called.</summary>
    private sealed class BothSource : IInPlaceSourceCache<Item>
    {
        public int InPlaceBatches { get; private set; }

        public ValueTask<SourceSnapshot<Item>[]> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken)
        {
            InPlaceBatches++;
            return ValueTask.FromResult<SourceSnapshot<Item>[]>([.. keys.Select(key => new SourceSnapshot<Item>(SourceRead<Item>.Found(new Item($"in place {key}"))))]);
        }

        public ValueTask<SourceRead<Item>[]?> ReadManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<SourceRead<Item>> GetAsync(string key, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<SourceSnapshot<Item>> ReadSnapshotAsync(string key, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<WriteResult> SetAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<AddResult> TryAddAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask<WriteResult[]> WriteManyAsync(IReadOnlyList<KeyValuePair<string, Item?>> entries, CacheExpiry expiry, SourceBatchProgress progress, CancellationToken cancellationToken) => throw Unexpected();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw Unexpected();

        private static InvalidOperationException Unexpected() => new("Only the batch of the in-place source may be called.");
    }
}
