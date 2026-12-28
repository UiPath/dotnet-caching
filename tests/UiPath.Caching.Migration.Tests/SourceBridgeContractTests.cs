namespace UiPath.Caching.Migration.Tests;

public sealed class SourceBridgeContractTests : RouterTestBase
{
    private const string Key = "tenant:1/user 2";
    private static readonly TimeSpan LocalCap = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cached_null_obeys_the_registration_policy(bool cacheNulls)
    {
        var node = NewNode(useLibrary: _ => false, cacheNulls: cacheNulls);
        node.SourceBackend.NullKeys.Add(Key);
        var generated = new Item("generated");

        var first = await node.Cache.GetOrAddAsync(Key, _ => Task.FromResult<Item?>(generated), cancellationToken: Ct);
        first.Should().Be(cacheNulls ? null : generated);
        node.IsLocal(Key).Should().Be(cacheNulls);
        node.SourceBackend.Reads.Should().Be(cacheNulls ? 1 : 2, "a fill that finds the key reads what it holds");
        node.SourceBackend.Writes.Should().Be(cacheNulls ? 0 : 1);
        node.LibraryBackend.Log.Should().BeEmpty();
    }

    [Theory]
    [InlineData(ReadOutcome.Absent, false)]
    [InlineData(ReadOutcome.Unavailable, false)]
    [InlineData(ReadOutcome.Unreadable, true)]
    public async Task Only_an_unreadable_source_answer_tries_the_library(ReadOutcome outcome, bool triesLibrary)
    {
        var node = NewNode(useLibrary: _ => false);
        var item = new Item("stored");
        Store[Key] = item;
        node.SourceBackend.ReadOverride = outcome;

        (await node.Cache.TryGetAsync(Key, Ct)).Should().Be(triesLibrary ? item : null);
        node.LibraryBackend.Reads.Should().Be(triesLibrary ? 1 : 0);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Source_writes_receive_the_caller_key_and_resolved_expiry(bool create, bool expiring)
    {
        var node = NewNode(useLibrary: _ => false);
        var value = new Item("value");
        var lifetime = TimeSpan.FromMinutes(2);
        DateTimeOffset? deadline = expiring ? Clock.GetUtcNow() + lifetime : null;
        var expiry = expiring ? CacheExpiry.After(lifetime) : CacheExpiry.Default;

        if (create)
        {
            (await node.Cache.TryCreateAsync(Key, value, expiry, Ct)).Should().Be(AddOutcome.Added);
            node.SourceBackend.Log.Should().Equal($"create:{Key}");
        }
        else
        {
            (await node.Cache.SetAsync(Key, value, expiry, Ct)).Should().Be(WriteOutcome.Committed);
            node.SourceBackend.Log.Should().Equal($"set:{Key}");
        }

        node.SourceBackend.LastDeadline.Should().Be(deadline);
        node.LibraryBackend.Log.Should().BeEmpty();
        Store[Key].Should().Be(value);
    }

    [Fact]
    public async Task A_router_write_invalidates_the_older_peer_even_when_library_start_fails()
    {
        var peer = Peer();
        var node = NewNode(bridge: peer.Bridge, lazyLibrary: () => throw new InvalidOperationException("library offline"));
        await peer.Bridge.SubscriptionCompleted.Task.WaitAsync(Ct);
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        var old = new Item("old");
        var updated = new Item("updated");
        Store[Key] = old;
        (await peer.ReadAsync(Key, Ct)).Should().Be(old);

        (await node.Cache.SetAsync(Key, updated, cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);

        (await peer.ReadAsync(Key, Ct)).Should().Be(updated);
        peer.Bridge.Published.Should().Equal(new BridgeMessage(BridgeMessageKind.Key, CacheName, Key, Origin: node.Source.ToString()));
        Bus.Published.Should().Be(0);
    }

    [Fact]
    public async Task A_legacy_key_message_evicts_only_its_key_and_does_not_echo()
    {
        var peer = Peer();
        var node = await ConnectAsync(peer);
        Store[Key] = new Item("old");
        Store["other"] = new Item("other");
        await node.Cache.TryGetAsync(Key, Ct);
        await node.Cache.TryGetAsync("other", Ct);

        await peer.RemoveAsync(Key, Ct);

        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
        node.IsLocal("other").Should().BeTrue();
        peer.Bridge.Published.Should().BeEmpty();
        Bus.Published.Should().Be(0);
    }

    [Fact]
    public async Task Clear_evicts_the_older_peer_before_the_scan_and_again_after_a_mid_scan_read()
    {
        var peer = Peer();
        var node = await ConnectAsync(peer);
        var old = new Item("old");
        Store[Key] = old;
        (await peer.ReadAsync(Key, Ct)).Should().Be(old);
        node.SourceBackend.BeforeClear = async () =>
        {
            peer.HasLocal(Key).Should().BeFalse();
            (await peer.ReadAsync(Key, Ct)).Should().Be(old);
        };

        await node.Router.ClearAsync(CacheName, Ct);

        (await peer.ReadAsync(Key, Ct)).Should().BeNull();
        node.SourceBackend.Clears.Should().Be(1);
        var clear = new BridgeMessage(BridgeMessageKind.Clear, CacheName, Origin: node.Source.ToString());
        peer.Bridge.Published.Should().Equal(clear, clear);
    }

    [Fact]
    public async Task An_undelivered_legacy_message_leaves_the_router_copy_only_until_its_local_cap()
    {
        var peer = Peer();
        var node = await ConnectAsync(peer);
        var old = new Item("old");
        Store[Key] = old;
        (await node.Cache.TryGetAsync(Key, Ct)).Should().Be(old);
        peer.ChannelDown = true;

        await peer.RemoveAsync(Key, Ct);

        Clock.Advance(LocalCap - TimeSpan.FromTicks(1));
        (await node.Cache.TryGetAsync(Key, Ct)).Should().Be(old);
        node.SourceBackend.Reads.Should().Be(1);
        Clock.Advance(TimeSpan.FromTicks(1));
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
        node.SourceBackend.Reads.Should().Be(2);
    }

    private LegacyCachePeer Peer() => new(CacheName, new FakeBackend(Store, Clock));

    private async Task<TestNode> ConnectAsync(LegacyCachePeer peer)
    {
        var node = NewNode(useLibrary: _ => false, localCap: LocalCap, bridge: peer.Bridge);
        await peer.Bridge.SubscriptionCompleted.Task.WaitAsync(Ct);
        return node;
    }
}
