using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Writes and deletes that meet a stage change between two real servers.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveWriteWaitRedisTests(TwoServerFixture fixture, ITestOutputHelper output)
{
    private const string Key = "k";
    private const string HashKey = "h";
    private const string Miss = "";
    private const int Done = 5;

    // The steps of a pending state move the clock too, in all by less than the time a write may wait.
    private const int PendingSteps = 180;
    private static readonly TimeSpan PendingPause = TimeSpan.FromMilliseconds(50);

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);

    // Each with what a read may find after it over the string v1, or the hash of a and b. A field write may delete the key instead, which a read then loads again; the field alone would be wrong.
    private static readonly Dictionary<string, (Func<InstanceMoveRig, ValueTask<WriteResult>> Send, string[] Reads)> Operations = new()
    {
        ["set"] = (rig => rig.Client.SetAsync(Key, new Item("v2"), null, Ct), ["v2"]),
        ["remove"] = (rig => rig.Client.RemoveAsync(Key, Ct), [Miss]),
        ["hash set"] = (rig => rig.HashClient.SetAsync(HashKey, Fields("c"), Replace, Ct), ["c"]),
        ["hash merge"] = (rig => rig.HashClient.SetAsync(HashKey, Fields("c"), Merge, Ct), ["a b c", Miss]),
        ["hash field removal"] = (rig => rig.HashClient.RemoveFieldsAsync(HashKey, ["b"], Ct), ["a", Miss]),
        ["hash remove"] = (rig => rig.HashClient.RemoveAsync(HashKey, Ct), [Miss]),
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The stage changes, or the exit fence rises, before the n-th command the write sends to a side.
    public static TheoryData<string, bool, bool, bool, int> Places()
    {
        var data = new TheoryData<string, bool, bool, bool, int>();
        foreach (var name in Operations.Keys)
        {
            foreach (var place in Enumerable.Range(0, 32))
            {
                data.Add(name, (place & 1) == 0, (place & 2) == 0, (place & 4) == 0, (place >> 3) + 1);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Places))]
    public async Task A_write_lands_whichever_of_its_commands_a_stage_change_comes_before(string name, bool noOrigin, bool fence, bool source, int command)
    {
        InstanceMoveRig? opened = null;
        var sent = -1;
        IDatabase Cut(IDatabase database) => BeforeEach(database, async () =>
        {
            if (sent >= 0 && ++sent == command)
            {
                await (fence ? FenceAsync(opened!) : MovedOnAsync(opened!, KeyMoveStates.Copied));
            }
        });
        await using var rig = opened = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions
        {
            NoOrigin = noOrigin,
            Durable = noOrigin,
            EffectsOnSrc = database => source ? Cut(database) : database,
            EffectsOnDst = database => source ? database : Cut(database),
        });
        if (fence)
        {
            await MovedOnAsync(rig, KeyMoveStates.Copied);
        }

        await rig.UseAsync(fence ? KeyMoveStates.Copied : KeyMoveStates.Copying);
        (await SetAsync(rig, hash: false, "v1")).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.SetAsync(HashKey, Fields("a", "b"), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        using var broken = new KeyMoveMeterRecorder(KeyMoveTelemetry.ContractBrokenInstrument, rig.Kit.Group);
        sent = 0;

        var result = await rig.EndsAsync(Operations[name].Send(rig));

        result.Outcome.Should().Be(WriteOutcome.Committed);
        output.WriteLine($"commands: {sent}");
        broken.Measured.Should().BeEmpty();
        Operations[name].Reads.Should().Contain(await FoundAsync(rig, name));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_after_one_that_lost_its_token_is_refused_at_once(bool hash)
    {
        InstanceMoveRig? opened = null;
        var sent = -1;
        await using var rig = opened = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions
        {
            EffectsOnSrc = database => BeforeEach(database, async () =>
            {
                // The effect, then the check of its token.
                if (sent >= 0 && ++sent == 2)
                {
                    await opened!.Kit.RawSrc.KeyDeleteAsync(opened.Records(RecordSide.Src, Key).Effect.Tokens);
                }
            }),
        });
        await rig.UseAsync(KeyMoveStates.Copying);
        sent = 0;

        (await RemoveAsync(rig, hash)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await RemoveAsync(rig, hash)).Outcome.Should().Be(WriteOutcome.NotSent);

        rig.Runtime.CatchUps.Should().Be(0);
    }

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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_waits_when_its_node_reads_the_records_of_a_commit_halfway(bool hash)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true });
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await fleet.SetFlagAsync(InstanceMoveEndToEndTests.Forward[0].Flag);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(InstanceMoveEndToEndTests.Forward[0].Stage);
        await fleet.StoreDurableAsync(false);
        await fleet.ReadStateAsync();

        await fleet.WithRunningClockAsync(WriteAsync());

        async Task WriteAsync()
        {
            var write = hash ? fleet.HashCache(0).SetAsync(Key, Fields("a"), Ct).AsTask() : fleet.Cache(0).SetAsync("items:a", new Item("v"), token: Ct).AsTask();
            var began = await KeyMoveKit.ServerTimeAsync(mux.GetDatabase());
            while (await KeyMoveKit.ServerTimeAsync(mux.GetDatabase()) - began < TimeSpan.FromMilliseconds(300))
            {
                write.IsCompleted.Should().BeFalse("the write waits for the commit");
            }

            await fleet.StoreDurableAsync(true);

            (await write).Should().BeTrue();
        }
    }

    [Fact]
    public async Task No_write_answers_false_while_a_move_goes_there_and_back_and_then_to_its_end()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true, PendingPause = PendingPause });
        await using var time = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst! + InstanceMoveFleet.PatientClock);
        await using var load = new WriteLoad(fleet, time.GetDatabase());

        await fleet.WithRunningClockAsync(load.WhileAsync(async () =>
        {
            await ForwardAsync(fleet, last: 4);
            await fleet.SetFlagAsync(InstanceMoveFleet.Off);
            await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: PendingSteps);
            await ForwardAsync(fleet, Done);
        }));

        output.WriteLine($"{load.Calls} calls, {load.Failed.Count} answered false, the longest call {load.Longest.Time.TotalMilliseconds:F0} ms, a {load.Longest.Name}");
        var reasons = string.Join(Environment.NewLine, load.Failed.GroupBy(call => call).Select(calls => $"{calls.Key}: {calls.Count()}").Order(StringComparer.Ordinal));
        output.WriteLine(reasons);
        output.WriteLine(string.Join(Environment.NewLine, load.Refusals.GroupBy(span => span.From).Select(spans => $"refused from {spans.Key}: {spans.Max(span => span.Time).TotalMilliseconds:F0} ms").Order(StringComparer.Ordinal)));
        load.Calls.Should().BeGreaterThan(1000);
        load.Failed.Should().BeEmpty("a write that meets a stage change waits for the state, but these did not: {0}{1}{2}", reasons, Environment.NewLine, fleet.Diagnostics());
    }

    // The stage was already pending when the replica went, so every node waits with its writes until the leader goes on with the primary only.
    [Theory]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copied)]
    [InlineData(true, KeyMoveStates.Done)]
    [InlineData(false, KeyMoveStates.Done)]
    public async Task No_write_answers_false_when_a_replica_goes_after_the_check_of_a_stage(bool source, string stage)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", "Only a server with a replica can lose it.");
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true, PendingPause = PendingPause });
        await using var time = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst! + InstanceMoveFleet.PatientClock);
        await using var load = new WriteLoad(fleet, time.GetDatabase());
        (string Stage, int Flag)[] stages = [.. InstanceMoveEndToEndTests.Forward, (KeyMoveStates.Done, Done)];
        await fleet.SetFlagAsync(stages[0].Flag);
        await fleet.StampDryRunAsync();
        Func<Task>? attach = null;
        try
        {
            await fleet.WithRunningClockAsync(load.WhileAsync(async () =>
            {
                foreach (var (next, flag) in stages.TakeWhile(step => step.Stage != stage))
                {
                    await fleet.SetFlagAsync(flag);
                    await fleet.AdvanceAsync(next, steps: PendingSteps);
                }

                await fleet.SetFlagAsync(stages.Single(step => step.Stage == stage).Flag);
                await fleet.CutCommitAsync(
                    stage,
                    () => attach = InstanceMoveFleet.DetachReplicaAsync(source ? TwoServerFixture.Src! : TwoServerFixture.Dst!).GetAwaiter().GetResult(),
                    PendingSteps,
                    InstanceMoveFleet.CommitCut.Pending);
                foreach (var (next, flag) in stages.SkipWhile(step => step.Stage != stage))
                {
                    await fleet.SetFlagAsync(flag);
                    await fleet.AdvanceAsync(next, steps: PendingSteps);
                }
            }));
        }
        finally
        {
            await (attach?.Invoke() ?? Task.CompletedTask);
        }

        output.WriteLine($"{load.Calls} calls, {load.Failed.Count} answered false, the longest call {load.Longest.Time.TotalMilliseconds:F0} ms, a {load.Longest.Name}");
        load.Failed.Should().BeEmpty(fleet.Diagnostics());
        (await fleet.ReplicaModeAsync(source ? RecordSide.Src : RecordSide.Dst)).Should().Be("unconfirmed");
        fleet.Alerts.Should().ContainSingle(alert => alert.Code == "replica_unconfirmed", fleet.Diagnostics());
    }

    private static async Task ForwardAsync(InstanceMoveFleet fleet, int last)
    {
        await fleet.SetFlagAsync(InstanceMoveEndToEndTests.Forward[0].Flag);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in InstanceMoveEndToEndTests.Forward.Append((KeyMoveStates.Done, Done)).Where(step => step.Item2 <= last))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage, steps: PendingSteps);
        }
    }

    // Runs work before each script or transaction the database sends.
    private static IDatabase BeforeEach(IDatabase database, Func<Task> work)
    {
        return InterceptingProxy.Wrap(database, (method, args) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) when args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] => AfterWorkAsync(() => database.ScriptEvaluateAsync(script, keys, values, flags)),
            nameof(IDatabase.CreateTransaction) => Transaction(database.CreateTransaction()),
            _ => InterceptingProxy.Proceed,
        });

        ITransaction Transaction(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, args) =>
            method.Name == nameof(ITransaction.ExecuteAsync) && args is [CommandFlags flags] ? AfterWorkAsync(() => transaction.ExecuteAsync(flags)) : InterceptingProxy.Proceed);

        async Task<TResult> AfterWorkAsync<TResult>(Func<Task<TResult>> send)
        {
            await work();
            return await send();
        }
    }

    // The leader fences both controls to leave copied, then gives up: a transition into the same stage lifts the fences. The node reads that at its third poll.
    private static async Task FenceAsync(InstanceMoveRig rig)
    {
        var state = (await rig.Kit.ReadStateAsync())!;
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            await rig.Raw(side).HashSetAsync(rig.Records(side, Key).Effect.Control, MoveScripts.ExitFenceEpochField, state.Ep + 1);
        }

        rig.Runtime.CatchingUp = async () =>
        {
            if (rig.Runtime.CatchUps == 3)
            {
                await MovedOnAsync(rig, state.State);
                rig.Runtime.Current = await rig.Kit.ReadStateAsync();
            }
        };
    }

    // The value, or the names of the fields.
    private static async Task<string> FoundAsync(InstanceMoveRig rig, string name) => name.StartsWith("hash", StringComparison.Ordinal)
        ? string.Join(' ', ((await rig.HashClient.ReadAsync(HashKey, null, Ct)).Fields?.Keys ?? []).Order(StringComparer.Ordinal))
        : (await rig.Client.ReadAsync(Key, Ct)).Value?.Name ?? Miss;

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
    private sealed class WriteLoad(InstanceMoveFleet fleet, IDatabase time) : IAsyncDisposable
    {
        private const int Nodes = 2;

        // Each node has one flow for its strings and one for its hashes.
        private const int Flows = 2 * Nodes;

        private readonly AsyncLocal<Call?> _running = new();
        private readonly Lock _gate = new();
        private readonly SemaphoreSlim _turns = new(Flows, Flows);
        private int _calls;

        public ConcurrentQueue<string> Failed { get; } = new();

        /// <summary>How long a node answered false to every write of a key, by the clock of the destination, and the state it began in.</summary>
        public ConcurrentQueue<(string From, TimeSpan Time)> Refusals { get; } = new();

        /// <summary>The longest call and the state it began in.</summary>
        public (TimeSpan Time, string Name) Longest { get; private set; }

        public int Calls => Volatile.Read(ref _calls);

        public async Task WhileAsync(Func<Task> move)
        {
            for (var node = 0; node < Nodes; node++)
            {
                fleet.WriterOf(node).Unwritten = Ended;
            }

            fleet.Jumps = BetweenCallsAsync;
            using var moved = new CancellationTokenSource();
            var running = Task.Run(() => Task.WhenAll(Enumerable.Range(0, Nodes).SelectMany(node => new[] { StringsAsync(node, moved.Token), HashesAsync(node, moved.Token) })), Ct);
            try
            {
                await move();
            }
            finally
            {
                fleet.Jumps = null;
                await moved.CancelAsync();
                await running;
            }
        }

        /// <summary>A write of unknown outcome holds its key by this clock, which a node that stops waits for.</summary>
        public ValueTask DisposeAsync()
        {
            fleet.Clock.Advance(TimeSpan.FromMinutes(5));
            _turns.Dispose();
            return ValueTask.CompletedTask;
        }

        private async Task BetweenCallsAsync(Action jump)
        {
            for (var flow = 0; flow < Flows; flow++)
            {
                await _turns.WaitAsync(Ct);
            }

            jump();
            _turns.Release(Flows);
        }

        private async Task StringsAsync(int node, CancellationToken moved)
        {
            var cache = fleet.Cache(node);
            var key = $"items:w{node}";
            var writer = new Writer(node);
            while (!moved.IsCancellationRequested)
            {
                await CallAsync(writer, "set", () => cache.SetAsync(key, new Item("v"), token: Ct));
                await CallAsync(writer, "remove", () => cache.RemoveAsync(key, Ct));
            }
        }

        private async Task HashesAsync(int node, CancellationToken moved)
        {
            var cache = fleet.HashCache(node);
            var key = $"w{node}";
            var writer = new Writer(node);
            while (!moved.IsCancellationRequested)
            {
                await CallAsync(writer, "hash set", () => cache.SetAsync(key, Fields("a", "b"), Ct));
                await CallAsync(writer, "hash merge", () => cache.SetAsync(key, Fields("c"), new HashCacheEntryOptions { SetOption = HashCacheSetOption.HashReplace }, Ct));
                await CallAsync(writer, "hash field removal", () => cache.RemoveFieldsAsync(key, ["a"], Ct));
                await CallAsync(writer, "hash remove", () => cache.RemoveAsync(key, Ct));
            }
        }

        private async Task CallAsync(Writer writer, string name, Func<ValueTask<bool>> send)
        {
            await _turns.WaitAsync(Ct);
            try
            {
                await SendAsync(writer, name, send);
            }
            finally
            {
                _turns.Release();
            }
        }

        private async Task SendAsync(Writer writer, string name, Func<ValueTask<bool>> send)
        {
            Interlocked.Increment(ref _calls);
            var state = fleet.Followed(writer.Node);
            var call = new Call($"{state?.State} {state?.Direction}");
            _running.Value = call;
            var began = await NowAsync();
            var done = await send();
            var ended = await NowAsync();
            lock (_gate)
            {
                Longest = Longest.Time > ended - began ? Longest : (ended - began, $"{name} at {call.At}");
            }

            if (!done)
            {
                Failed.Enqueue($"{name} at {call.At}: {call.Reason ?? "no result of the move"}");
                writer.Refused ??= (call.At, began);
            }
            else if (writer.Refused is { } since)
            {
                Refusals.Enqueue((since.From, ended - since.Began));
                writer.Refused = null;
            }
        }

        private Task<DateTimeOffset> NowAsync() => KeyMoveKit.ServerTimeAsync(time);

        // Runs in the flow of the call the result belongs to.
        private void Ended(InstanceWriteResult result)
        {
            if (_running.Value is { } call)
            {
                call.Reason = $"{result.Outcome} {result.Reason ?? "with no reason"}";
            }
        }

        private sealed class Call(string at)
        {
            public string At => at;

            public string? Reason { get; set; }
        }

        // One flow of calls, and since when each of them answers false.
        private sealed class Writer(int node)
        {
            public int Node => node;

            public (string From, DateTimeOffset Began)? Refused { get; set; }
        }
    }
}
