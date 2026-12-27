using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Random interleavings of loads, removals and writes on layered caches whose stores, undos and events are late.</summary>
public class FillAfterPeerRemoveModelTests(ITestOutputHelper output)
{
    private const int Runs = 500;
    private const int Steps = 24;

    private static readonly CachePolicy Policy = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10) };
    private static readonly CachePolicy FailSafe = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), FailSafeEnabled = true, FailSafeDistributedEnabled = true };

    [Theory]
    [InlineData(2, false)]
    [InlineData(3, false)]
    [InlineData(4, false)]
    [InlineData(2, true)]
    [InlineData(3, true)]
    [InlineData(4, true)]
    public async Task Every_node_ends_with_nothing_or_the_current_value(int count, bool announcesFills)
    {
        var model = await RunAsync(count, takesBack: true, writes: true, announcesFills);
        model.Stale.Should().Be(0, model.Shortest);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Every_node_ends_with_nothing_or_the_current_hash(int count)
    {
        using var peers = new PeerCluster(Clock()) { AutoDeliver = false };
        var nodes = Enumerable.Range(0, count).Select(i => new HashNode(peers, peers.Add($"n{i}"))).ToArray();
        peers.Carry = (from, ev) => Array.Find(nodes, node => node.Peer == from)!.Published(ev, to => peers.Deliver(((HashNode)to).Peer, ev));

        var model = await RunAsync(nodes, writes: true, $"{count} nodes of hashes");

        model.Stale.Should().Be(0, model.Shortest);
    }

    [Fact]
    public async Task The_model_finds_old_values_when_no_store_is_taken_back()
    {
        var model = await RunAsync(3, takesBack: false, writes: true);
        model.Stale.Should().BePositive();
    }

    [Theory]
    [InlineData(3, false)]
    [InlineData(4, false)]
    [InlineData(3, true)]
    [InlineData(4, true)]
    public async Task Without_writes_an_undo_starts_no_chain(int count, bool announcesFills)
    {
        var model = await RunAsync(count, takesBack: true, writes: false, announcesFills);
        model.Undos.Should().BePositive();
        model.Chains.Should().Be(0);
        model.Stale.Should().Be(0, model.Shortest);
    }

    private static ManualTimeProvider Clock() => new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    /// <summary>Fills are announced when every load finds an expired copy, which a peer may serve too.</summary>
    private async Task<FillRaceModel> RunAsync(int count, bool takesBack, bool writes, bool announcesFills = false)
    {
        using var peers = new CachePeers(Clock()) { AutoDeliver = false, StaleCopies = announcesFills };
        var nodes = Enumerable.Range(0, count).Select(i => new Node(peers, peers.Add($"n{i}", new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 0 }))).ToArray();
        peers.Carry = (from, ev) => Array.Find(nodes, node => node.Peer == from)!.Published(ev, to => peers.Deliver(((Node)to).Peer, ev));
        if (!takesBack)
        {
            foreach (var node in nodes)
            {
                node.Peer.Cache.TakeNothingBack();
            }
        }

        var model = await RunAsync(nodes, writes, $"{count} nodes, takes back {takesBack}, writes {writes}, announces fills {announcesFills}");
        if (!writes)
        {
            nodes.Sum(node => node.Peer.Published.Count(ev => ev.Type == KnownEventTypes.CacheSet)).Should().Match(sets => announcesFills ? sets > 0 : sets == 0);
        }

        return model;
    }

    private async Task<FillRaceModel> RunAsync(FillRaceNode[] nodes, bool writes, string what)
    {
        var model = new FillRaceModel(nodes, writes);
        await model.RunAsync(Runs, Steps, seed: 17);
        output.WriteLine($"{what}: {model.Stale} of {Runs} runs end stale, {model.Removals} removals, {model.Undos} undos, {model.Chains} chains. Shortest: {model.Shortest}");
        return model;
    }

    private sealed class Node : FillRaceNode
    {
        private readonly CachePeers _peers;

        public Node(CachePeers peers, CachePeers.Node peer)
        {
            _peers = peers;
            Peer = peer;
            peer.Inner.Sending = Sending;
            peer.Inner.OnRefresh = static (_, _) => Task.FromResult(true);
        }

        public CachePeers.Node Peer { get; }

        protected override int Undoing => Peer.Cache.StoredFills?.Undoing ?? 0;

        protected override bool UndoWaits => Peer.Cache.StoredFills?.Waiting > 0;

        public override Task RemoveAsync(string key) => Peer.Cache.RemoveAsync<string>(key, Ct).AsTask();

        /// <summary>A wide write is told as a clear of the topic.</summary>
        public override Task WriteAsync(string key, string value, bool wide) => wide
            ? Peer.Cache.SetManyAsync<string>([new KeyValuePair<CacheKey, string?>(key, value)], Policy, Ct).AsTask()
            : Peer.Cache.SetAsync(key, value, Policy, Ct).AsTask();

        public override Task RefreshAsync(string key) => Peer.Cache.RefreshAsync<string>(key, Policy, Ct).AsTask();

        public override string? Stored(string key) => (string?)_peers.Store.Values.GetValueOrDefault(key);

        public override async Task<string?> ReadAsync(string key) => await Peer.Cache.GetAsync<string>(key, Policy, Ct);

        protected override async Task LoadAsync(string key, int slot, Func<CancellationToken, Task<string>> generator)
        {
            if (_peers.StaleCopies)
            {
                _peers.Store.Stale[key] = ("older", Clock().GetUtcNow().AddSeconds(-1), Clock().GetUtcNow().AddMinutes(5));
            }

            if (slot < Slots - 1)
            {
                await Peer.Cache.GetOrAddAsync<string>(key, async token => await generator(token), _peers.StaleCopies ? FailSafe : Policy, Ct);
                return;
            }

            await Peer.Cache.GetOrAddAsync<string, string>(
                [new KeyValuePair<CacheKey, string>(key, key)],
                async (keys, token) => [new KeyValuePair<string, string?>(keys[0], await generator(token))],
                Policy,
                Ct);
        }
    }

    /// <summary>The value is one field of the hash; a merge writes another.</summary>
    private sealed class HashNode : FillRaceNode
    {
        private const string Field = "f";

        private readonly PeerCluster _peers;

        public HashNode(PeerCluster peers, PeerCluster.Node peer)
        {
            _peers = peers;
            Peer = peer;
            peer.Inner.Sending = Sending;
        }

        public PeerCluster.Node Peer { get; }

        public override bool Merges => true;

        protected override int Undoing => Peer.Cache.StoredFills?.Undoing ?? 0;

        protected override bool UndoWaits => Peer.Cache.StoredFills?.Waiting > 0;

        public override Task RemoveAsync(string key) => Peer.Cache.RemoveAsync<string>(key, Ct).AsTask();

        public override Task WriteAsync(string key, string value, bool wide) => wide
            ? Peer.Cache.SetManyAsync<string>([new KeyValuePair<CacheKey, IDictionary<string, string?>>(key, Hash(value))], new HashCacheEntryOptions(SetOption: HashCacheSetOption.KeyReplace), Policy, Ct).AsTask()
            : Peer.Cache.SetAsync<string>(key, Hash(value), Policy, Ct).AsTask();

        public override Task RefreshAsync(string key) => Peer.Cache.RefreshAsync<string>(key, Policy, Ct).AsTask();

        public override Task MergeAsync(string key) => Peer.Cache.SetAsync<string>(key, new Dictionary<string, string?> { ["m"] = "1" }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Policy, Ct).AsTask();

        public override string? Stored(string key) => _peers.Redis.Read(key).Value?.TryGetValue(Field, out var value) == true ? value : null;

        public override async Task<string?> ReadAsync(string key) => (await Peer.Cache.GetAsync<string>(key, Policy, Ct))?.TryGetValue(Field, out var value) == true ? value : null;

        protected override Task LoadAsync(string key, int slot, Func<CancellationToken, Task<string>> generator) =>
            Peer.Cache.GetOrAddAsync<string>(key, async token => Hash(await generator(token)), Policy, Ct).AsTask();

        private static Dictionary<string, string?> Hash(string value) => new() { [Field] = value };
    }
}
