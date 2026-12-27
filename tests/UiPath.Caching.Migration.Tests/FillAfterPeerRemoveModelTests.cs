using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Migration.Tests;

/// <summary>Random interleavings of loads, removals and writes on nodes whose stores, undos and events are late.</summary>
public sealed class FillAfterPeerRemoveModelTests(ITestOutputHelper output) : RouterTestBase
{
    private const int Runs = 2500;
    private const int Steps = 24;

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Every_node_ends_with_nothing_or_the_current_value(int count)
    {
        var model = await RunAsync(count, takesBack: true, writes: true);
        model.Stale.Should().Be(0, model.Shortest);
    }

    [Fact]
    public async Task The_model_finds_old_values_when_no_store_is_taken_back()
    {
        var model = await RunAsync(3, takesBack: false, writes: true);
        model.Stale.Should().BePositive();
    }

    [Theory]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Without_writes_an_undo_starts_no_chain(int count)
    {
        var model = await RunAsync(count, takesBack: true, writes: false);
        model.Undos.Should().BePositive();
        model.Chains.Should().Be(0);
        model.Stale.Should().Be(0, model.Shortest);
    }

    private async Task<FillRaceModel> RunAsync(int count, bool takesBack, bool writes)
    {
        var nodes = Enumerable.Range(0, count).Select(_ => new Node(NewNode(), Store)).ToArray();
        var bySource = nodes.ToDictionary(node => node.Source);
        Bus.Carry = (ev, to, deliver) => bySource[ev.Source!].Published(ev, node =>
        {
            if (((Node)node).Source == to)
            {
                deliver();
            }
        });
        if (!takesBack)
        {
            foreach (var node in nodes)
            {
                node.Router.Cache.TakeNothingBack();
            }
        }

        var model = new FillRaceModel(nodes, writes);
        await model.RunAsync(Runs, Steps, seed: 17);
        output.WriteLine($"{count} nodes, takes back {takesBack}, writes {writes}: {model.Stale} of {Runs} runs end stale, {model.Removals} removals, {model.Undos} undos, {model.Chains} chains. Shortest: {model.Shortest}");
        return model;
    }

    private sealed class Node : FillRaceNode
    {
        private readonly Dictionary<string, Item> _store;

        public Node(TestNode node, Dictionary<string, Item> store)
        {
            Router = node;
            _store = store;
            node.LibraryBackend.UsesPlainBatch = true;
            node.LibraryBackend.StoresBatchLoads = true;
            node.LibraryBackend.InFlight = _ => Sending(removal: false) ?? Task.CompletedTask;
            node.LibraryBackend.RemoveInFlight = _ => Sending(removal: true) ?? Task.CompletedTask;
        }

        public TestNode Router { get; }

        public Uri Source => Router.Source;

        protected override int Undoing => Router.Cache.StoredFills?.Undoing ?? 0;

        protected override bool UndoWaits => Router.Cache.StoredFills?.Waiting > 0;

        protected override bool LastSlotOverwrites => true;

        public override Task RemoveAsync(string key) => Router.Cache.RemoveAsync(key, Ct).AsTask();

        public override Task WriteAsync(string key, string value, bool wide) => Router.Cache.SetAsync(key, new Item(value), default, Ct).AsTask();

        public override Task RefreshAsync(string key) => Router.Cache.RefreshAsync(key, default, Ct).AsTask();

        public override string? Stored(string key)
        {
            lock (_store)
            {
                return _store.GetValueOrDefault(key)?.Name;
            }
        }

        public override async Task<string?> ReadAsync(string key) => (await Router.Cache.TryGetAsync(key, Ct))?.Name;

        protected override async Task LoadAsync(string key, int slot, Func<CancellationToken, Task<string>> generator)
        {
            if (slot < Slots - 1)
            {
                await Router.Cache.GetOrAddAsync(key, async token => new Item(await generator(token)), default, Ct);
                return;
            }

            await ((ICache<Item>)Router.Cache).GetOrAddAsync<string>(
                [new KeyValuePair<CacheKey, string>(new CacheKey(key), key)],
                async (keys, token) =>
                {
                    var made = new Item(await generator(token));
                    return [new KeyValuePair<string, Item?>(keys[0], made)];
                },
                Ct);
        }
    }
}
