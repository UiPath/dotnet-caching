using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Writes and deletes that meet a stage change between two real servers.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveWriteWaitRedisTests(TwoServerFixture fixture, ITestOutputHelper output)
{
    private const string Key = "k";
    private const string Refused = "refused";
    private const int Done = 5;

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task A_write_of_a_node_that_has_not_read_the_committed_state_lands_under_it(bool hash, bool remove, bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin });
        await rig.UseAsync(KeyMoveStates.Copying);
        (await SetAsync(rig, hash, "v1")).Outcome.Should().Be(WriteOutcome.Committed);
        await MovedOnAsync(rig, KeyMoveStates.Copied);

        var result = await (remove ? RemoveAsync(rig, hash) : SetAsync(rig, hash, "v2"));

        result.Outcome.Should().Be(WriteOutcome.Committed);
        rig.Runtime.CatchUps.Should().Be(1);
        (await ReadAsync(rig, hash)).Should().Be(remove ? null : "v2");
    }

    // While copying, a field write of a cache with an origin deletes the key; once copied it lands on the whole hash.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_field_write_that_would_have_deleted_the_key_under_the_old_state_lands_as_a_field_write_under_the_new_one(bool remove)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        (await rig.HashClient.SetAsync(Key, Fields("a", "b"), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await MovedOnAsync(rig, KeyMoveStates.Copied);

        var result = remove
            ? await rig.HashClient.RemoveFieldsAsync(Key, ["b"], Ct)
            : await rig.HashClient.SetAsync(Key, Fields("c"), Merge, Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.ReadAsync(Key, null, Ct)).Fields!.Keys.Should().BeEquivalentTo(remove ? ["a"] : ["a", "b", "c"]);
    }

    // The promotion the write needs first is refused for the newer identity, so nothing of the write was sent.
    [Fact]
    public async Task A_field_write_with_no_origin_whose_promotion_met_a_newer_identity_promotes_under_it_and_lands()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        await rig.UseAsync(KeyMoveStates.Off);
        (await rig.HashClient.SetAsync(Key, Fields("a", "b"), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await rig.UseAsync(KeyMoveStates.Copying);
        await MovedOnAsync(rig, KeyMoveStates.Copied, KeyMoveStates.Copying);

        (await rig.HashClient.SetAsync(Key, Fields("c"), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.ReadAsync(Key, null, Ct)).Fields!.Keys.Should().BeEquivalentTo("a", "b", "c");
    }

    [Fact]
    public async Task No_write_is_refused_for_a_state_its_node_has_not_read_while_a_move_goes_there_and_back_and_then_to_its_end()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true, PendingPause = TimeSpan.FromSeconds(1) });
        await using var load = new WriteLoad(fleet);

        await fleet.WithRunningClockAsync(load.WhileAsync(async () =>
        {
            await ForwardAsync(fleet, last: 4);
            await fleet.SetFlagAsync(InstanceMoveFleet.Off);
            await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 90);
            await ForwardAsync(fleet, Done);
        }));

        output.WriteLine($"{load.Calls} calls, {load.Failed.Count} answered false");
        output.WriteLine(string.Join(Environment.NewLine, load.Failed.GroupBy(call => call).Select(calls => $"{calls.Key}: {calls.Count()}").Order(StringComparer.Ordinal)));
        load.Calls.Should().BeGreaterThan(1000);
        load.Failed.Where(cause => cause.StartsWith(Refused, StringComparison.Ordinal)).Should().BeEmpty("a write that meets a stage change waits for the state: " + fleet.Diagnostics());
    }

    private static async Task ForwardAsync(InstanceMoveFleet fleet, int last)
    {
        await fleet.SetFlagAsync(InstanceMoveEndToEndTests.Forward[0].Flag);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in InstanceMoveEndToEndTests.Forward.Append((KeyMoveStates.Done, Done)).Where(step => step.Item2 <= last))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage, steps: 90);
        }
    }

    // The servers go through the stages; the node still holds the state it had, until it catches up.
    private static async Task MovedOnAsync(InstanceMoveRig rig, params string[] stages)
    {
        foreach (var stage in stages)
        {
            var state = (await rig.Kit.ReadStateAsync())!;
            (await rig.Kit.RunAsync(state, TwoServerKit.Target(state, stage) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        }

        rig.Runtime.CatchingUp = async () => rig.Runtime.Current = await rig.Kit.ReadStateAsync();
    }

    private static Dictionary<string, Item?> Fields(params string[] names) => names.ToDictionary(name => name, name => (Item?)new Item(name));

    private static ValueTask<WriteResult> SetAsync(InstanceMoveRig rig, bool hash, string value) => hash
        ? rig.HashClient.SetAsync(Key, new Dictionary<string, Item?> { ["a"] = new Item(value) }, Replace, Ct)
        : rig.Client.SetAsync(Key, new Item(value), null, Ct);

    private static ValueTask<WriteResult> RemoveAsync(InstanceMoveRig rig, bool hash) => hash ? rig.HashClient.RemoveAsync(Key, Ct) : rig.Client.RemoveAsync(Key, Ct);

    private static async Task<string?> ReadAsync(InstanceMoveRig rig, bool hash) => hash
        ? (await rig.HashClient.ReadAsync(Key, null, Ct)).Fields?["a"]?.Name
        : (await rig.Client.ReadAsync(Key, Ct)).Value?.Name;

    /// <summary>Both nodes set and remove strings, hashes and hash fields through the cache, one call after the other for each key.</summary>
    private sealed class WriteLoad(InstanceMoveFleet fleet) : IAsyncDisposable
    {
        private const int Nodes = 2;

        private readonly MeterListener _meters = new();
        private readonly AsyncLocal<Call?> _running = new();
        private readonly ConcurrentDictionary<(int Node, string? State), bool> _closed = new();
        private int _calls;

        public ConcurrentQueue<string> Failed { get; } = new();

        public int Calls => Volatile.Read(ref _calls);

        public async Task WhileAsync(Func<Task> move)
        {
            _meters.InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Name is RouterTelemetry.RouterPending or KeyMoveTelemetry.ContractBrokenInstrument)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _meters.SetMeasurementEventCallback<long>((instrument, _, _, _) => Measured(instrument.Name));
            _meters.Start();
            using var moved = new CancellationTokenSource();
            var running = Task.Run(() => Task.WhenAll(Enumerable.Range(0, Nodes).SelectMany(node => new[] { StringsAsync(node, moved.Token), HashesAsync(node, moved.Token) })), Ct);
            try
            {
                await move();
            }
            finally
            {
                await moved.CancelAsync();
                await running;
            }
        }

        /// <summary>A write of unknown outcome holds its key by this clock, which a node that stops waits for.</summary>
        public ValueTask DisposeAsync()
        {
            _meters.Dispose();
            fleet.Clock.Advance(TimeSpan.FromMinutes(5));
            return ValueTask.CompletedTask;
        }

        private async Task StringsAsync(int node, CancellationToken moved)
        {
            var cache = fleet.Cache(node);
            var key = $"items:w{node}";
            while (!moved.IsCancellationRequested)
            {
                await CallAsync(node, "set", () => cache.SetAsync(key, new Item("v"), token: Ct));
                await CallAsync(node, "remove", () => cache.RemoveAsync(key, Ct));
            }
        }

        private async Task HashesAsync(int node, CancellationToken moved)
        {
            var cache = fleet.HashCache(node);
            var key = $"w{node}";
            while (!moved.IsCancellationRequested)
            {
                await CallAsync(node, "hash set", () => cache.SetAsync(key, Fields("a", "b"), Ct));
                await CallAsync(node, "hash merge", () => cache.SetAsync(key, Fields("c"), new HashCacheEntryOptions { SetOption = HashCacheSetOption.HashReplace }, Ct));
                await CallAsync(node, "hash field removal", () => cache.RemoveFieldsAsync(key, ["a"], Ct));
                await CallAsync(node, "hash remove", () => cache.RemoveAsync(key, Ct));
            }
        }

        private async Task CallAsync(int node, string name, Func<ValueTask<bool>> send)
        {
            Interlocked.Increment(ref _calls);
            var call = new Call { Node = node, State = fleet.Followed(node) };
            _running.Value = call;
            if (!await send())
            {
                Failed.Enqueue(await CauseAsync(call) ?? $"{Refused} {name} at {call.State?.State} {call.State?.Direction}");
            }
        }

        // The two causes that no wait of a write covers: a state the writer closed, and the fence of a last stage.
        private async Task<string?> CauseAsync(Call call)
        {
            if (call.Unknown)
            {
                return "unknown outcome";
            }

            if (_closed.ContainsKey((call.Node, call.State?.Id)) || _closed.ContainsKey((call.Node, fleet.Followed(call.Node)?.Id)))
            {
                return "contract closed";
            }

            return call.State is { State: KeyMoveStates.Copied } copied && await fleet.LeftAsync(copied) ? "exit fenced" : null;
        }

        // Runs in the flow of the call that made the measurement.
        private void Measured(string instrument)
        {
            if (_running.Value is not { } call)
            {
                return;
            }

            if (instrument == RouterTelemetry.RouterPending)
            {
                call.Unknown = true;
                return;
            }

            _closed.TryAdd((call.Node, call.State?.Id), true);
            _closed.TryAdd((call.Node, fleet.Followed(call.Node)?.Id), true);
        }

        private sealed class Call
        {
            public required int Node { get; init; }

            public required StateRecord? State { get; init; }

            public bool Unknown { get; set; }
        }
    }
}
