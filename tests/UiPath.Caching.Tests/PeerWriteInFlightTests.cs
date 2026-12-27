using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A write of this node whose reply comes after a peer's later write was heard leaves no older value in the local tier.</summary>
public class PeerWriteInFlightTests
{
    private const string Key = "k";

    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    public enum Write
    {
        Set,
        SetBatch,
        SetMany,
        TryAdd,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Write.Set, true)]
    [InlineData(Write.Set, false)]
    [InlineData(Write.SetBatch, true)]
    [InlineData(Write.SetBatch, false)]
    [InlineData(Write.SetMany, true)]
    [InlineData(Write.SetMany, false)]
    [InlineData(Write.TryAdd, true)]
    [InlineData(Write.TryAdd, false)]
    public async Task A_write_that_returns_after_a_peer_s_later_write_was_heard_does_not_keep_the_older_value(Write write, bool read)
    {
        using var c = new CachePeers(Clock);
        var (node, other) = (c.Add("a"), c.Add("b"));
        if (read)
        {
            await node.Cache.GetAsync<string>(Key, Ct);
        }

        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = WriteAsync(node, write, "earlier");
        early.IsCompleted.Should().BeFalse();
        await other.Cache.SetAsync(Key, "later", Ct);

        held.SetResult();
        await early;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_background_write_promoted_while_a_peer_s_write_is_delivered_does_not_stay(bool committing)
    {
        using var c = new CachePeers(Clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        await node.Cache.SetAsync(Key, "earlier", new CachePolicy { BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = false }, Ct);
        await CachePeers.Until(() => c.Store.Values.Values.Contains("earlier"));
        await other.Cache.SetAsync(Key, "later", Ct);

        if (committing)
        {
            await node.Dispatch.DeliverAsAnEntryCommits(Promote, () => c.Deliver(node, other.Published[^1]));
        }
        else
        {
            node.Dispatch.Telling = Promote;
            c.Deliver(node, other.Published[^1]);
        }

        node.Dispatch.Ran();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");

        void Promote()
        {
            held.SetResult();
            node.Settled().GetAwaiter().GetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peer_s_refresh_delivered_while_this_node_replaces_or_removes_the_value_does_not_put_it_back(bool removed)
    {
        using var c = new CachePeers(Clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await other.Cache.SetAsync(Key, "older", Ct);
        await node.Cache.GetAsync<string>(Key, Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), null, Ct);

        node.Dispatch.Telling = () => _ = removed
            ? node.Cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult()
            : node.Cache.SetAsync(Key, "mine", Ct).AsTask().GetAwaiter().GetResult();
        c.Deliver(node, other.Published[^1]);

        node.Dispatch.Ran();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(removed ? null : "mine");
    }

    [Fact]
    public async Task A_write_during_which_only_another_key_changed_is_kept()
    {
        using var c = new CachePeers(Clock);
        var (node, other) = (c.Add("a"), c.Add("b"));
        await other.Cache.SetAsync(Key, "older", Ct);
        var stored = c.Store.Values.Keys.Single();
        stored.Should().EndWith(Key);
        var another = Enumerable.Range(0, 100).Select(i => $"o{i}").First(o => BackgroundWrites.Stripe(stored[..^Key.Length] + o) != BackgroundWrites.Stripe(stored));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var write = WriteAsync(node, Write.Set, "mine");
        await other.Cache.SetAsync(another, "later", Ct);

        held.SetResult();
        await write;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("mine");
        node.Inner.SingleReads.Should().Be(0);
    }

    [Theory]
    [InlineData(Write.Set)]
    [InlineData(Write.SetBatch)]
    [InlineData(Write.SetMany)]
    [InlineData(Write.TryAdd)]
    [InlineData(Write.Set, true)]
    public async Task A_write_does_not_wait_for_the_subscription_to_its_topic_and_neither_it_nor_a_read_keeps_a_copy_until_then(Write write, bool background = false)
    {
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        PeerSubscriptions.Take(subscribe => PeerSubscriptions.Elsewhere(() =>
        {
            subscribe();
            subscribed.SetResult();
        }));
        using var c = new CachePeers(Clock);
        var node = c.Add("a");
        using var open = new ManualResetEventSlim();
        var subscribing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.BeforeSubscribe = _ =>
        {
            subscribing.TrySetResult();
            open.Wait(TimeSpan.FromSeconds(10));
        };

        await WriteAsync(node, write, "first", new CachePolicy { BackgroundDistributedWrite = background });
        await subscribing.Task;
        var stored = c.Store.Values.Single(v => v.Key.EndsWith(Key, StringComparison.Ordinal));
        stored.Value.Should().Be("first", "a background write goes in the foreground meanwhile");
        Held().Should().BeFalse();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("first");
        Held().Should().BeFalse();

        open.Set();
        await subscribed.Task;
        await node.Cache.GetAsync<string>(Key, Ct);
        Held().Should().BeTrue();
        await WriteAsync(node, Write.Set, "second");
        var reads = node.Inner.SingleReads;
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("second");
        node.Inner.SingleReads.Should().Be(reads);

        bool Held() => node.Local.TryGetValue(stored.Key, out _);
    }

    [Fact]
    public async Task A_background_write_made_in_the_foreground_until_the_topic_is_heard_keeps_its_place_before_the_next_one()
    {
        Action? subscribe = null;
        PeerSubscriptions.Take(run => subscribe = run);
        using var c = new CachePeers(Clock);
        var node = c.Add("a");
        var background = new CachePolicy { BackgroundDistributedWrite = true };
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var first = node.Cache.SetAsync(Key, "first", background, Ct).AsTask();
        node.Inner.AfterWrite = null;
        subscribe!();

        (await node.Cache.SetAsync(Key, "second", background, Ct)).Should().BeTrue();
        held.SetResult();
        (await first).Should().BeTrue();
        await node.Settled();

        c.Store.Values.Values.Should().Equal("second");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("second");
        node.Inner.SingleReads.Should().Be(0);
    }

    [Theory]
    [InlineData(Write.Set)]
    [InlineData(Write.SetBatch)]
    [InlineData(Write.SetMany)]
    [InlineData(Write.TryAdd)]
    public async Task A_write_whose_topic_ends_as_it_starts_does_not_keep_the_older_value(Write write)
    {
        using var c = new CachePeers(Clock);
        var (node, other) = (c.Add("a"), c.Add("b"));
        using var ending = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        var ended = new Dispatch(ending).Topic();
        node.TopicOf = _ => ended;
        PeerSubscriptions.Take(subscribe =>
        {
            subscribe();
            node.TopicOf = null;
            ending.OnCompleted();
        });
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = WriteAsync(node, write, "earlier");
        await other.Cache.SetAsync(Key, "later", Ct);

        held.SetResult();
        await early;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task A_generated_value_the_distributed_tier_refuses_is_kept_though_the_topic_is_not_heard_yet(bool batch, bool background)
    {
        using var c = new CachePeers(Clock);
        var node = c.Add("a");
        node.Inner.Refuses = true;
        var policy = new CachePolicy { BackgroundDistributedWrite = background };
        var generated = 0;
        string?[] got = [];
        // Runs while the topic is being subscribed to.
        node.TopicOf = _ =>
        {
            node.TopicOf = null;
            got = [Get().GetAwaiter().GetResult(), Get().GetAwaiter().GetResult()];
            return null;
        };

        await node.Cache.SetAsync("another", "x", Ct);

        got.Should().Equal("1", "1");

        async Task<string?> Get() => batch
            ? (await node.Cache.GetOrAddAsync<string, int>([new(Key, 0)], (states, _) => Task.FromResult<KeyValuePair<int, string?>[]>([new(states[0], $"{++generated}")]), policy, Ct))[0].Value
            : await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>($"{++generated}"), policy, Ct);
    }

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    public async Task A_generated_value_the_distributed_tier_refuses_stays_when_only_a_loss_was_heard_meanwhile(bool batch, bool changed, bool stays)
    {
        using var c = new CachePeers(Clock);
        var (node, other) = (c.Add("a"), c.Add("b"));
        using var subject = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        node.TopicOf = _ => new Dispatch(subject).Topic();
        await node.Cache.GetAsync<int?>("n", Ct);
        node.TopicOf = null;
        await node.Cache.GetAsync<string>(Key, Ct);
        node.Inner.Refuses = true;
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var generated = 0;

        var first = Get();
        if (changed)
        {
            await other.Cache.RemoveAsync<string>(Key, Ct);
        }

        subject.Invalidate(MissedEventsReason.Lost);
        held.SetResult();

        (await first).Should().Be("1");
        (await Get()).Should().Be(stays ? "1" : "2", "a peer's change of the key is newer than the value, a loss is not known to be");

        async Task<string?> Get() => batch
            ? (await node.Cache.GetOrAddAsync<string, int>([new(Key, 0)], (states, _) => Task.FromResult<KeyValuePair<int, string?>[]>([new(states[0], $"{++generated}")]), null, Ct))[0].Value
            : await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>($"{++generated}"), null, Ct);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(8, true)]
    public async Task A_background_write_held_back_until_the_topic_is_heard_orders_the_writes_only_when_there_can_be_background_writes(int limit, bool orders)
    {
        PeerSubscriptions.Take(static _ => { });
        using var c = new CachePeers(Clock);
        var node = c.Add("a", new InMemoryRedisCacheOptions { MaxBackgroundWrites = limit });

        (await node.Cache.SetAsync(Key, "mine", new CachePolicy { BackgroundDistributedWrite = true }, Ct)).Should().BeTrue();

        CachePeers.OrdersWrites(node.Cache).Should().Be(orders);
    }

    [Theory]
    [InlineData(Write.Set)]
    [InlineData(Write.SetBatch)]
    [InlineData(Write.SetMany)]
    public async Task A_value_written_while_disconnected_stays_when_another_topic_loses_events_meanwhile(Write write)
    {
        using var c = new CachePeers(Clock);
        var node = c.Add("a");
        using var subject = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        var another = new Dispatch(subject);
        node.TopicOf = _ => another.Topic();
        await node.Cache.GetAsync<int?>("n", Ct);
        node.TopicOf = null;
        another.Hold("n");
        node.Inner.IsConnected = false;

        another.Telling = () => WriteAsync(node, write, "mine").GetAwaiter().GetResult();
        subject.Invalidate(MissedEventsReason.Lost);

        another.Ran();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("mine");
    }

    [Fact]
    public async Task A_cache_without_a_distributed_tier_watches_no_topic_and_keeps_what_it_writes_while_an_event_is_told()
    {
        using var c = new CachePeers(Clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", distributed: false), c.Add("b"));
        await node.Cache.SetAsync(Key, "first", Ct);
        await other.Cache.SetAsync(Key, "theirs", Ct);

        node.Dispatch.Telling = () => node.Cache.SetAsync(Key, "mine", Ct).AsTask().GetAwaiter().GetResult();
        c.Deliver(node, other.Published[^1]);

        node.Dispatch.Ran();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("mine");
        node.Subscribers.OfType<IFirstObserver<ICacheEvent>>().Should().BeEmpty();
        c.Deliver(node, other.Published[^1]);
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    private static async Task WriteAsync(CachePeers.Node node, Write write, string value, CachePolicy? policy = null)
    {
        switch (write)
        {
            case Write.Set:
                (await node.Cache.SetAsync(Key, value, policy, Ct)).Should().BeTrue();
                break;
            case Write.SetBatch:
                (await node.Cache.SetAsync<string>([new(Key, value), new("other", value)], Ct)).Should().BeTrue();
                break;
            case Write.SetMany:
                (await node.Cache.SetManyAsync<string>([new(Key, value), new("other", value)], null, Ct)).Should().BeEmpty();
                break;
            default:
                (await node.Cache.TryAddAsync(Key, value, Ct)).Should().BeTrue();
                break;
        }
    }
}
