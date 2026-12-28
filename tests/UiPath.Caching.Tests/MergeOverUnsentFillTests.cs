using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A hash generated in the background is kept ahead of its write, and merges are laid over it: when the write leaves nothing in the shared tier, they go with it.</summary>
public class MergeOverUnsentFillTests
{
    private const string Key = "k";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly CachePolicy Background = new() { BackgroundDistributedWrite = true };
    private static readonly HashCacheEntryOptions Merge = new(SetOption: HashCacheSetOption.HashReplace);
    private static readonly HashCacheEntryOptions Replace = new(SetOption: HashCacheSetOption.KeyReplace);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    public async Task Merges_laid_over_a_fill_that_gives_way_to_them_are_dropped_with_it(bool versioned, int merges)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned);
        var (held, removing) = HoldRemoval(node);
        await FillAsync(node);
        for (var i = 1; i <= merges; i++)
        {
            await SetAsync(node, $"f{i}", Merge, Background);
        }

        Held(node).Should().HaveCount(merges + 1);
        held.SetResult();
        await removing;
        await node.Settled();

        c.Redis.Fields().Should().HaveCount(merges).And.NotContainKey("f0");
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    public async Task Merges_laid_over_a_fill_that_finds_the_key_are_dropped_with_it(bool versioned, int merges)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned);
        var sent = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? null : sent.Task;
        await FillAsync(node);
        for (var i = 1; i <= merges; i++)
        {
            await SetAsync(node, $"f{i}", Merge, Background);
        }

        Held(node).Should().HaveCount(merges + 1);
        c.Redis.Write(Key, Fields("peer"), Replace, default, counted: versioned);
        sent.SetResult();
        await node.Settled();

        c.Redis.Fields().Should().HaveCount(merges + 1).And.ContainKey("peer").And.NotContainKey("f0");
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_whole_background_write_after_a_fill_that_gives_way_stays_with_what_is_merged_over_it(bool versioned, bool finds)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned);
        var (held, removing) = finds ? (new TaskCompletionSource(), Task.CompletedTask) : HoldRemoval(node);
        if (finds)
        {
            node.Inner.Sending = removal => removal ? null : held.Task;
        }

        await FillAsync(node);
        await SetAsync(node, "f1", Merge, Background);
        await SetAsync(node, "f2", Replace, Background);
        await SetAsync(node, "f3", Merge, Background);

        if (finds)
        {
            c.Redis.Write(Key, Fields("peer"), Replace, default, counted: versioned);
        }

        held.SetResult();
        await removing;
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f2", "f3"));
        Held(node).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_whole_write_issued_while_a_merge_goes_with_its_fill_is_not_removed()
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned: false);
        var (held, removing) = HoldRemoval(node);
        await FillAsync(node);
        await SetAsync(node, "f1", Merge, Background);
        var written = Task.CompletedTask;
        var writer = new Thread(() => written = SetAsync(node, "f2", Replace, Background)) { IsBackground = true };
        node.BeforeRemove = () =>
        {
            writer.Start();

            // Until it waits for the key's local turn, or has stored where the merge was.
            Until(() => writer.Join(0) || writer.ThreadState.HasFlag(ThreadState.WaitSleepJoin)).Should().BeTrue();
        };

        held.SetResult();
        await removing;
        await node.Settled();
        writer.Join(Bound).Should().BeTrue();
        await written;
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f2"));
        Held(node).Should().BeEquivalentTo(Fields("f2"));
    }

    [Fact]
    public async Task A_peer_s_update_beside_a_fill_that_gives_way_leaves_no_field_of_it()
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = c.Add("a");
        var peer = c.Add("b");
        var (held, removing) = HoldRemoval(node);
        await FillAsync(node);
        await SetAsync(peer, "f1", Replace, null);
        await SetAsync(peer, "f2", Merge, null);

        held.SetResult();
        await removing;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields() ?? new Dictionary<string, string?>());
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task An_awaited_merge_beside_a_fill_that_gives_way_leaves_no_field_of_it(bool versioned, bool first)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned);
        var held = new TaskCompletionSource();
        Task merging;
        if (first)
        {
            node.Inner.Hold = held.Task;
            merging = SetAsync(node, "f1", Merge, null);
            node.Inner.Hold = null;
            await FillAsync(node);
        }
        else
        {
            var (landing, removing) = HoldRemoval(node);
            await FillAsync(node);
            merging = Task.WhenAll(removing, SetAsync(node, "f1", Merge, null));
            _ = held.Task.ContinueWith(_ => landing.SetResult(), TaskScheduler.Default);
        }

        held.SetResult();
        await merging;
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f1"));
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_fill_whose_write_fails_stays_with_what_is_merged_over_it_while_nothing_lands(bool versioned, bool throws)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, versioned);
        var failing = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? null : failing.Task;
        await FillAsync(node);
        await SetAsync(node, "f1", Merge, Background);
        node.Inner.Refuses = true;

        if (throws)
        {
            failing.SetException(new TimeoutException());
        }
        else
        {
            failing.SetResult();
        }

        await node.Settled();

        c.Redis.Fields().Should().BeNull();
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1"), "in an outage the local copy is the fallback");
    }

    // Past the first background write: before it, one beside an awaited write is done in the foreground.
    private static async Task<PeerCluster.Node> StartAsync(PeerCluster c, bool versioned)
    {
        var node = c.Add("a", peerFieldUpdates: versioned);
        await SetAsync(node, "warm", Replace, Background);
        await node.Settled();
        await node.Cache.RemoveAsync<string>(Key, Ct);
        return node;
    }

    private static (TaskCompletionSource Held, Task Removing) HoldRemoval(PeerCluster.Node node)
    {
        var held = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? held.Task : null;
        return (held, node.Cache.RemoveAsync<string>(Key, Ct).AsTask());
    }

    private static async Task FillAsync(PeerCluster.Node node)
    {
        await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<IDictionary<string, string?>>(Fields("f0")), Background, Ct);
        Held(node).Should().BeEquivalentTo(Fields("f0"));
    }

    private static async Task SetAsync(PeerCluster.Node node, string field, HashCacheEntryOptions options, CachePolicy? policy) =>
        await node.Cache.SetAsync<string>(Key, Fields(field), options, policy, Ct);

    private static Dictionary<string, string?> Fields(params string[] fields) => fields.ToDictionary(static f => f, static f => (string?)f);

    private static IDictionary<string, string?>? Held(PeerCluster.Node node) => node.Local.TryGetValue(Key, out ICacheEntry<IDictionary<string, string?>>? held) ? held!.Value : null;

    private static bool Until(Func<bool> reached)
    {
        for (var look = 0; look < 5_000_000; look++)
        {
            if (reached())
            {
                return true;
            }

            Thread.Yield();
        }

        return false;
    }
}
