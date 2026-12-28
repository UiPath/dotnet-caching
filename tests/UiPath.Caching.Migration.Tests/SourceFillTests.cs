namespace UiPath.Caching.Migration.Tests;

/// <summary>A get-or-add that stores on the application's own client: it creates the key only when absent, so a value written while the generator ran wins.</summary>
public sealed class SourceFillTests : RouterTestBase
{
    private static readonly Item Old = new("old");
    private static readonly Item New = new("new");

    /// <summary>Each way a made value gets to the source, for a call for one key and for a batch.</summary>
    public static TheoryData<string, bool> Ways =>
    [
        ("source", false),
        ("source", true),
        ("bypass", false),
        ("bypass", true),
        ("bypass, no library", false),
        ("bypass, no library", true),
        ("library gave no answer", false),
        ("library gave no answer", true),
        ("library refused the value", false),
        ("library refused the value", true),
    ];

    [Theory]
    [MemberData(nameof(Ways))]
    public async Task A_direct_write_while_the_generator_runs_stays_and_is_the_answer(string way, bool batch)
    {
        var node = Node(way);

        var loaded = await LoadAsync(node, batch, () => Put("k", New));

        loaded.Should().Be(New);
        Stored("k").Should().Be(New);
        Stored("other").Should().Be(batch ? Old : null);
        node.IsLocal("k").Should().Be(!way.StartsWith("bypass", StringComparison.Ordinal), "a call in bypass fills no local tier");
    }

    [Theory]
    [MemberData(nameof(Ways))]
    public async Task A_miss_costs_one_read_and_one_create_and_a_lost_one_a_read_more(string way, bool batch)
    {
        var node = Node(way);
        string[] read = way == "library refused the value" ? [] : ["read:k"];

        await LoadAsync(node, batch, static () => { });
        node.SourceBackend.Log.Where(OfKey).Should().Equal([.. read, "create:k"]);
        Remove("k");
        node.Core.Tier.Evict(new LocalKey(CacheName, "k"));
        await LoadAsync(node, batch, () => Put("k", New));

        node.SourceBackend.Log.Where(OfKey).Should().Equal([.. read, "create:k", .. read, "create:k", "read:k"]);
    }

    [Theory]
    [MemberData(nameof(Ways))]
    public async Task A_lost_fill_tells_no_peer_and_goes_to_no_other_client(string way, bool batch)
    {
        var (node, peer) = (Node(way), NewNode());

        await LoadAsync(node, batch, () =>
        {
            Put("k", New);
            peer.Cache.TryGetAsync("k", Ct).AsTask().IsCompletedSuccessfully.Should().BeTrue();
        });
        if (way != "bypass, no library")
        {
            // Without a library the retry of its start never ends, and nothing is there to tell a peer with.
            await RunBackgroundAsync(node, TimeSpan.FromSeconds(1));
        }

        peer.IsLocal("k").Should().BeTrue();
        Bus.Events.Should().NotContain(static told => told.Key == "k");
        node.LibraryBackend.FillCalls.Should().Be(way == "library refused the value" ? (batch ? 2 : 1) : 0);
        node.Cache.PendingKeyCount.Should().Be(0);
    }

    [Theory]
    [InlineData("source", false)]
    [InlineData("source", true)]
    [InlineData("bypass", false)]
    [InlineData("bypass", true)]
    [InlineData("bypass, no library", false)]
    [InlineData("bypass, no library", true)]
    public async Task A_null_cached_while_the_generator_runs_is_the_answer(string way, bool batch)
    {
        var node = Node(way, cacheNulls: true);

        var loaded = await LoadAsync(node, batch, () => node.SourceBackend.NullKeys.Add("k"));

        loaded.Should().BeNull();
        node.SourceBackend.NullKeys.Should().Contain("k");
        node.SourceBackend.Writes.Should().Be(0);
    }

    // A read answers such a row as a miss, so one that stayed would run the generator on every call.
    [Theory]
    [InlineData("source", false, false)]
    [InlineData("source", true, false)]
    [InlineData("bypass", false, false)]
    [InlineData("bypass", true, false)]
    [InlineData("source", false, true)]
    [InlineData("source", true, true)]
    [InlineData("bypass", false, true)]
    [InlineData("bypass", true, true)]
    public async Task A_row_that_reads_as_a_miss_is_replaced(string way, bool batch, bool storedNull)
    {
        var node = Node(way);
        if (storedNull)
        {
            node.SourceBackend.NullKeys.Add("k");
        }
        else
        {
            Put("k", New);
            node.SourceBackend.ReadOverride = node.LibraryBackend.ReadOverride = ReadOutcome.Unreadable;
        }

        var loaded = await LoadAsync(node, batch, static () => { });

        loaded.Should().Be(Old);
        Stored("k").Should().Be(Old);
        node.SourceBackend.Log.Where(OfKey).Where(static entry => entry != "read:k").Should().Equal("create:k", "set:k");
        node.SourceBackend.ReadOverride = node.LibraryBackend.ReadOverride = null;
        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(Old);
    }

    [Theory]
    [InlineData("gone", false)]
    [InlineData("gone", true)]
    [InlineData("no answer", false)]
    [InlineData("no answer", true)]
    public async Task A_fill_that_lost_to_a_row_it_cannot_read_leaves_the_made_value_with_the_caller_alone(string row, bool batch)
    {
        var node = Node("source");

        var loaded = await LoadAsync(node, batch, () =>
        {
            node.SourceBackend.CreateOverride = AddOutcome.Exists;
            node.SourceBackend.ReadOverride = row == "gone" ? null : ReadOutcome.Unavailable;
        });

        loaded.Should().Be(Old);
        Stored("k").Should().BeNull();
        node.IsLocal("k").Should().BeFalse();
        node.SourceBackend.Writes.Should().Be(0);
        node.LibraryBackend.FillCalls.Should().Be(0);
        node.Cache.PendingKeyCount.Should().Be(0);
    }

    [Theory]
    [InlineData("unknown", false)]
    [InlineData("unknown", true)]
    [InlineData("throws", false)]
    [InlineData("throws", true)]
    public async Task A_create_with_no_answer_is_settled_as_a_write_that_may_have_landed(string end, bool batch)
    {
        var node = Node("source");

        var loaded = await LoadAsync(node, batch, () =>
        {
            node.SourceBackend.CreateOverride = AddOutcome.Unknown;
            node.SourceBackend.WriteFails = end == "throws" ? new TimeoutException("no answer") : null;
        });

        loaded.Should().Be(Old);
        node.SourceBackend.Log.Where(OfKey).Should().Equal("read:k", "create:k");
        node.IsLocal("k").Should().BeFalse();
        node.LibraryBackend.FillCalls.Should().Be(0);
        node.Cache.PendingKeyCount.Should().Be(batch ? 2 : 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_value_the_source_does_not_send_goes_to_the_library(bool batch)
    {
        var node = Node("source");
        node.SourceBackend.CreateOverride = AddOutcome.NotSent;

        (await LoadAsync(node, batch, static () => { })).Should().Be(Old);

        Stored("k").Should().Be(Old);
        node.LibraryBackend.FillCalls.Should().Be(batch ? 2 : 1);
    }

    // A value whose life ended while it was made is stored nowhere, and takes away nothing.
    [Theory]
    [InlineData("source")]
    [InlineData("bypass, no library")]
    public async Task A_value_that_is_dead_when_it_is_made_leaves_a_direct_write_alone(string way)
    {
        var node = Node(way);

        var loaded = await node.Cache.GetOrAddAsync(
            "k",
            _ =>
            {
                Put("k", New);
                Clock.Advance(TimeSpan.FromMinutes(2));
                return Task.FromResult<Item?>(Old);
            },
            CacheExpiry.At(Clock.GetUtcNow() + TimeSpan.FromMinutes(1)),
            Ct);

        loaded.Should().Be(Old);
        Stored("k").Should().Be(New);
        node.SourceBackend.Removes.Should().Be(0);
    }

    // While the calls of a bypass still run, the local tier is closed for the calls that started after it, also when their library read falls back to the source.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_winner_is_not_kept_while_the_local_tier_is_closed(bool batch)
    {
        var node = NewNode();
        var (started, release) = (Gate(), Gate());
        await node.Router.EnterBypassAsync(Ct);
        node.SourceBackend.AfterRead = async () =>
        {
            started.TrySetResult();
            await release.Task;
        };
        var held = node.Cache.TryGetAsync("held", Ct).AsTask();
        await started.Task;
        node.SourceBackend.AfterRead = null;
        var leave = node.Router.LeaveBypassAsync(Ct);
        await node.Time.WaitForTimerWhileRunningAsync(node.Core.SourceTimeout, leave, Ct);
        node.LibraryBackend.ReadOverride = ReadOutcome.Unavailable;

        var loaded = await LoadAsync(node, batch, () => Put("k", New));

        loaded.Should().Be(New);
        node.SourceBackend.Creates.Should().Be(batch ? 2 : 1);
        node.IsLocal("k").Should().BeFalse();
        release.SetResult();
        await held;
        await leave;
    }

    // The source may also answer the read of a cancelled call, here with a row that is replaced for any other call.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_call_cancelled_while_it_reads_the_winner_ends_cancelled_with_no_write(bool throws)
    {
        var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task<Item?> Make(CancellationToken token)
        {
            Put("k", New);
            node.SourceBackend.ReadOverride = throws ? null : ReadOutcome.Unreadable;
            node.SourceBackend.AfterRead = async () =>
            {
                await cts.CancelAsync();
                if (throws)
                {
                    cts.Token.ThrowIfCancellationRequested();
                }
            };
            return Task.FromResult<Item?>(Old);
        }

        var call = async () => await node.Cache.GetOrAddAsync("k", Make, default, cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeyCount.Should().Be(0, "the create wrote nothing");
        Stored("k").Should().Be(New);
    }

    [Fact]
    public async Task A_caller_that_shares_the_load_of_a_cancelled_one_gets_the_winner()
    {
        var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<Item?> Make(CancellationToken token)
        {
            entered.SetResult();
            await gate.Task;
            Put("k", New);
            node.SourceBackend.AfterRead = async () =>
            {
                node.SourceBackend.AfterRead = null;
                await cts.CancelAsync();
                cts.Token.ThrowIfCancellationRequested();
            };
            return Old;
        }

        var leader = node.Cache.GetOrAddAsync("k", Make, default, cts.Token).AsTask();
        await entered.Task;
        var follower = node.Cache.GetOrAddAsync("k", Make, default, Ct).AsTask();
        gate.SetResult();

        await leader.Invoking(task => task).Should().ThrowAsync<OperationCanceledException>();
        (await follower).Should().Be(New);
    }

    [Fact]
    public async Task A_call_cancelled_during_the_create_leaves_the_key_pending()
    {
        var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        node.SourceBackend.InFlight = async token =>
        {
            await cts.CancelAsync();
            token.ThrowIfCancellationRequested();
        };

        var call = async () => await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(Old), default, cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeyCount.Should().Be(1);
    }

    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static bool OfKey(string entry) => entry.EndsWith(":k", StringComparison.Ordinal);

    /// <summary>The value for the key <c>k</c>, asked for alone or in a batch with <c>other</c>. The generator first runs <paramref name="during"/> and then makes the old value.</summary>
    private static async Task<Item?> LoadAsync(TestNode node, bool batch, Action during)
    {
        if (!batch)
        {
            return await node.Cache.GetOrAddAsync(
                "k",
                _ =>
                {
                    during();
                    return Task.FromResult<Item?>(Old);
                },
                default,
                Ct);
        }

        var loaded = await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            [new("k", "k"), new("other", "other")],
            (states, _) =>
            {
                during();
                return Task.FromResult<KeyValuePair<string, Item?>[]>([.. states.Select(static state => new KeyValuePair<string, Item?>(state, Old))]);
            },
            Ct);
        loaded[1].Value.Should().Be(Old);
        return loaded[0].Value;
    }

    private TestNode Node(string way, bool cacheNulls = false)
    {
        var node = way switch
        {
            "source" => NewNode(_ => false, cacheNulls: cacheNulls),
            "bypass" => NewNode(bypass: TestFlag.On, cacheNulls: cacheNulls),
            "bypass, no library" => NewNode(lazyLibrary: static () => throw new InvalidOperationException("library offline"), cacheNulls: cacheNulls),
            _ => NewNode(cacheNulls: cacheNulls),
        };
        if (way == "library gave no answer")
        {
            node.LibraryBackend.ReadOverride = ReadOutcome.Unavailable;
        }
        else if (way == "library refused the value")
        {
            // It answers the read, then its connection is down.
            node.LibraryBackend.WriteOutcome = WriteOutcome.NotSent;
            node.LibraryBackend.ReadOverride = ReadOutcome.Absent;
        }

        return node;
    }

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

    private void Remove(string key)
    {
        lock (Store)
        {
            Store.Remove(key);
        }
    }
}
