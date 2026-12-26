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
        Recorded,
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
    [InlineData(Write.Recorded, true)]
    [InlineData(Write.Recorded, false)]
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
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_background_write_promoted_while_a_peer_s_write_is_delivered_does_not_stay(bool committing)
    {
        using var c = new CachePeers(Clock) { AutoDeliver = false, StoresAgain = true };
        var (node, other) = (c.Add("a"), c.Add("b"));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        await node.Cache.SetAsync(Key, "earlier", new CachePolicy { BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = false }, Ct);
        await CachePeers.Until(() => c.Store.Values.Values.Contains("earlier"));
        await other.Cache.SetAsync(Key, "later", Ct);
        var observers = node.Subscribers.ToArray();
        node.BeforeCommit = committing ? _ => Deliver() : null;

        held.SetResult();
        await node.Settled();
        node.BeforeCommit = null;
        if (!committing)
        {
            Deliver();
        }

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");

        void Deliver()
        {
            foreach (var observer in observers)
            {
                c.Deliver(observer, other.Published[^1]);
            }
        }
    }

    private static async Task WriteAsync(CachePeers.Node node, Write write, string value)
    {
        switch (write)
        {
            case Write.Set:
                (await node.Cache.SetAsync(Key, value, Ct)).Should().BeTrue();
                break;
            case Write.SetBatch:
                (await node.Cache.SetAsync<string>([new(Key, value), new("other", value)], Ct)).Should().BeTrue();
                break;
            case Write.SetMany:
                (await node.Cache.SetManyAsync<string>([new(Key, value), new("other", value)], null, Ct)).Should().BeEmpty();
                break;
            case Write.Recorded:
                (await ((IMigrationCache)node.Cache).WriteAsync(Key, value, Clock.GetUtcNow().AddHours(1), null, Ct)).Should().Be(StoreOutcome.Committed);
                break;
            default:
                (await node.Cache.TryAddAsync(Key, value, Ct)).Should().BeTrue();
                break;
        }
    }
}
