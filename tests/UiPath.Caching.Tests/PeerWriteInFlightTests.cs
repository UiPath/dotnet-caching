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
            default:
                (await node.Cache.TryAddAsync(Key, value, Ct)).Should().BeTrue();
                break;
        }
    }
}
