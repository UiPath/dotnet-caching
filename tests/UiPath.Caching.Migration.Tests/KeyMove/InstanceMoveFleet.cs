using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Routers on two real servers that move one group from the source to the destination through UseInstanceMove.</summary>
internal sealed class InstanceMoveFleet : IAsyncDisposable
{
    public const string Group = "g1";
    public const string CacheName = "items";
    public const string HashCacheName = "fields";
    public const string LibraryCacheName = "units";
    public const string SecondGroup = "g2";

    /// <summary>The flag of a group that does not move.</summary>
    public const int Off = 2;
    private const string Section = "RouterCaching";
    private const string NodeList = "caching:nodes";
    private const string UserPassword = "pw";
    private const string Acl = "ACL";
    private const string FormatMoveField = "rt:";
    private const string KeyMove = Section + ":KeyMove:";
    private const string ForeignSourceKeys = "foreign_source_keys=";
    private const int ListedForeignKeys = 10;
    private const int SourceDatabases = 16;

    // Well within one step, so each step passes the stable windows.
    private const string StableWindow = "00:00:01";

    // The clock moves only by Advance and runs ahead of the servers' clocks, so the server clock check is off.
    private const string ClockSkewOff = "-00:00:00.001";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(3);

    // Past the stable windows in one step and well inside the lease, so the leader keeps it; the lowered flag's hold takes a few steps.
    private static readonly TimeSpan StepPause = TimeSpan.FromSeconds(10);

    // Marks the flow of a timed mover step, so the timers it sets are told apart from those of the fleet's background loops.
    private static readonly AsyncLocal<bool> Stepping = new();

    private readonly string _id = Guid.NewGuid().ToString("N")[..8];

    private readonly List<ServiceProvider> _providers = [];
    private readonly List<Router> _nodes = [];
    private readonly List<ConnectionMultiplexer> _sources = [];
    private readonly ConcurrentQueue<KeyMoveAlert> _alerts = new();
    private readonly FleetOptions _options;
    private readonly System.Threading.Channels.Channel<TimeSpan> _stepTimers = System.Threading.Channels.Channel.CreateUnbounded<TimeSpan>();
    private int _flag = Off;
    private string _sourceEndpoint = string.Empty;
    private string _destinationEndpoint = string.Empty;

    private InstanceMoveFleet(FleetOptions options, DateTimeOffset now)
    {
        _options = options;
        Clock = new ManualTimeProvider(now, TimerCreated);
    }

    /// <summary>The definition of the library cache of the second group, with a prefix apart from the first one's.</summary>
    public static LibraryCacheDefinition<Item> SecondLibraryDefinition => LibraryCacheDefinition.Create<Item>("roles", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("lc2"));

    /// <summary>The definition of the library cache: the app's factory builds the cache from it, and the move registers it.</summary>
    public static LibraryCacheDefinition<Item> LibraryDefinition => LibraryCacheDefinition.Create<Item>(LibraryCacheName, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("lc"));

    public ManualTimeProvider Clock { get; }

    public IReadOnlyCollection<KeyMoveAlert> Alerts => _alerts;

    public Router Leader => _nodes[0];

    // The control records carry the library prefix, so each fleet has its own and leaves no record another fleet reads.
    public string LibraryPrefix => $"lib{_id}:";

    /// <summary>The key prefix of the app's connector on the source, and with <see cref="FleetOptions.SharedPrefix"/> on the destination too.</summary>
    public string SourcePrefix => _options.SharedPrefix ? $"app{_id}:" : _options.UntaggedSource ? $"s{_id}:" : $"{{s{_id}}}:";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The app of a library cache names its Redis keys with the factory's own strategy, which the move reads the keys of.
    private bool UsesLibraryKeys => _options.LibraryCache || _options.LibraryCacheOnly || _options.LibraryApplication;

    private KeyMoveNode LeaderNode => Leader.KeyMove!;

    private string User => "ime" + _id;

    public static async Task<InstanceMoveFleet> StartAsync(TwoServerFixture fixture, FleetOptions? options = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var fleet = new InstanceMoveFleet(options ?? new FleetOptions(), await KeyMoveKit.ServerTimeAsync(dst.GetDatabase()));
        try
        {
            await ClearNodeListAsync(TwoServerFixture.Src!);
            await ClearNodeListAsync(TwoServerFixture.Dst!);
            fleet._sourceEndpoint = fleet._options.SourceWithoutScripts ? await fleet.WithoutScriptsAsync(TwoServerFixture.Src!) : TwoServerFixture.Src!;
            fleet._destinationEndpoint = fleet._options.DestinationWithoutScripts ? await fleet.WithoutScriptsAsync(TwoServerFixture.Dst!) : TwoServerFixture.Dst!;
            for (var i = 0; i < fleet._options.Nodes; i++)
            {
                fleet._nodes.Add(await fleet.StartNodeAsync("n" + i));
            }

            if (fleet._options.Enable)
            {
                (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());
                await fleet.RecordClosedFormatMoveAsync();
            }

            return fleet;
        }
        catch
        {
            await fleet.DisposeAsync();
            throw;
        }
    }

    /// <summary>Sends the first-enable event of the group; nothing in the library sends it yet, so the fleet stands in for it.</summary>
    public async Task<InitResult> EnableAsync()
    {
        // The first state is written under a lease of its own, so no node may hold the group's lease then.
        foreach (var node in _nodes)
        {
            await node.KeyMove!.ReleaseLeaseAsync(Group);
        }

        var result = await LeaderNode.Runtime!.Store.EnableInstanceMoveAsync(Group, Ct);
        await ApplyAsync();
        return result;
    }

    /// <summary>Records the group's earlier format move as closed at its last stage, as the app's own format move leaves it; the instance move starts only after one.</summary>
    public async Task RecordClosedFormatMoveAsync()
    {
        var (db, key) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        await db.HashSetAsync(key, FormatMoveField + Group, $"{ClaimGrammar.Closed}|{Guid.NewGuid():N}|rt|1:{KeyMoveStates.Done}");
    }

    /// <summary>Leaves the group's earlier format move on the source as it ends: its state under no prefix, its claim field and its control record.</summary>
    public async Task LeaveFinishedFormatMoveAsync(FinishedFormatMove move)
    {
        var id = "fmt" + _id;
        var token = Guid.NewGuid().ToString("N");
        var stateId = move.StateId ?? id;
        await using var src = await ConnectionMultiplexer.ConnectAsync(_sourceEndpoint);
        await src.GetDatabase().HashSetAsync(
            new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group),
            [
                new(StateFields.State, KeyMoveStates.Done), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.Ep, 3), new(StateFields.Id, stateId),
                new(StateFields.Durable, "1"), new(StateFields.NPop, 0), new(StateFields.Swept, move.Swept ? stateId : string.Empty), new(StateFields.Claim, token),
            ]);
        var placement = LeaderNode.InstanceParts!.Placement;
        var (db, claim) = placement.Claim(RecordSide.Src);
        await db.HashSetAsync(claim, FormatMoveField + Group, $"{move.ClaimStatus}|{token}|rt|1:{KeyMoveStates.Done}");
        var (_, control) = placement.Control(RecordSide.Src, Group)[0];
        await db.HashSetAsync(control, [new(StateFields.Ep, 3), new(StateFields.Id, id), new(StateFields.State, move.ControlState), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, 0)]);
    }

    public ICache<Item> Cache(int node) => _nodes[node].Get<Item>(CacheName);

    public ICache<Item> Cache(int node, string name) => _nodes[node].Get<Item>(name);

    /// <summary>The cache the app's factory builds on <paramref name="node"/> from the library cache definition.</summary>
    public ICache<Item> LibraryCache(int node) => _providers[node].GetRequiredService<ICacheFactory>().CreateCacheFrom(LibraryDefinition);

    /// <summary>The cache the app's factory builds on <paramref name="node"/> from the library cache definition of the second group.</summary>
    public ICache<Item> SecondLibraryCache(int node) => _providers[node].GetRequiredService<ICacheFactory>().CreateCacheFrom(SecondLibraryDefinition);

    /// <summary>The key of <paramref name="key"/> in the library cache as Redis holds it, with no connector prefix: the default key casing lowers it.</summary>
    public string LibraryKey(string key) => $"{LibraryPrefix}s:lc:{key.ToLowerInvariant()}";

    /// <summary>The key of <paramref name="key"/> in the library cache of the second group as Redis holds it.</summary>
    public string SecondLibraryKey(string key) => $"{LibraryPrefix}s:lc2:{key.ToLowerInvariant()}";

    /// <summary>Puts a value of the library cache on the source as the app's factory wrote it: the factory writes it, the bytes go to the source under the source's connector prefix, and the factory's own key is deleted.</summary>
    public Task SeedLibrarySourceAsync(string key, Item value) => SeedSourceAsync(LibraryCache(0), LibraryKey(key), key, value);

    /// <summary>Puts a value of the second group's library cache on the source, as <see cref="SeedLibrarySourceAsync"/> does for the first.</summary>
    public Task SeedSecondLibrarySourceAsync(string key, Item value) => SeedSourceAsync(SecondLibraryCache(0), SecondLibraryKey(key), key, value);

    /// <summary>Puts a value of the routed cache on the source in the standard layout the move writes it in, as an earlier run of the move leaves it.</summary>
    public async Task SeedRoutedStandardSourceAsync(string key)
    {
        var name = new RedisStandardKeyFormat(RedisKeyFormat.Colon, LibraryPrefix + "n", CacheName).Format(key, StandardKeyParts.None);
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await src.GetDatabase().StringSetAsync(SourcePrefix + name, "routed");
    }

    /// <summary>Puts the node hash the app's own format negotiation keeps on the source, under the app's namespace, as it does while broadcast writes entry metadata.</summary>
    public async Task SeedApplicationNodeListSourceAsync()
    {
        var name = NodeListStore.KeyFor(new CacheOptions { KeyNamespace = "lib" + _id }, new RedisCacheOptions()).ToString();
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await src.GetDatabase().HashSetAsync(SourcePrefix + name, "node-" + _id, "advert");
    }

    /// <summary>The bytes of a library cache key on the destination server, or null.</summary>
    public Task<byte[]?> DestinationLibraryBytesAsync(string key) => DestinationBytesAsync(LibraryKey(key));

    /// <summary>The bytes of a key of the second group's library cache on the destination server, or null.</summary>
    public Task<byte[]?> DestinationSecondLibraryBytesAsync(string key) => DestinationBytesAsync(SecondLibraryKey(key));

    /// <summary>The bytes of a library cache key on the source server, or null.</summary>
    public Task<byte[]?> SourceLibraryBytesAsync(string key) => SourceBytesAsync(LibraryKey(key));

    /// <summary>The bytes of a key of the second group's library cache on the source server, or null.</summary>
    public Task<byte[]?> SourceSecondLibraryBytesAsync(string key) => SourceBytesAsync(SecondLibraryKey(key));

    public Task<StateRecord?> TryStateAsync() => LeaderNode.Runtime!.Store.ReadAsync(Group, Ct);

    public async Task<StateRecord> StateAsync() =>
        await LeaderNode.Runtime!.Store.ReadAsync(Group, Ct) ?? throw new InvalidOperationException("The state record is absent.");

    /// <summary>Sets the stage flag every node reads, and has each node read it.</summary>
    public async Task SetFlagAsync(int stage)
    {
        Volatile.Write(ref _flag, stage);
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Stages.StepAsync(Group, Ct);
            if (_options.SecondGroup)
            {
                await node.KeyMove.Stages.StepAsync(SecondGroup, Ct);
            }
        }

        await ApplyAsync();
    }

    /// <summary>One step of the leader's driver after every node applied the state and wrote its entry.</summary>
    public async Task<StepOutcome?> StepAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Stages.StepAsync(Group, Ct);
            if (_options.SecondGroup)
            {
                await node.KeyMove.Stages.StepAsync(SecondGroup, Ct);
            }
        }

        await ApplyAsync();
        await LeadAsync();
        var step = await LeaderNode.StepDriverAsync(Group, Ct);
        await ApplyAsync();
        return step;
    }

    /// <summary>Steps the leader's driver once, without the nodes reading the state it wrote.</summary>
    public async Task StepLeaderAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Stages.StepAsync(Group, Ct);
            if (_options.SecondGroup)
            {
                await node.KeyMove.Stages.StepAsync(SecondGroup, Ct);
            }
        }

        await LeadAsync();
        await LeaderNode.StepDriverAsync(Group, Ct);
    }

    /// <summary>Each node reads the state without acknowledging it, so its gate stays where it was.</summary>
    public async Task ReadStateAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Monitor.StepAsync(Group, Ct);
        }
    }

    /// <summary>How long ago the node last read the state.</summary>
    public TimeSpan? SinceStateRead(int node) => _nodes[node].KeyMove!.Monitor.SnapshotAge();

    /// <summary>Stores a pending form of the next state, as a transition writes it before its control records commit; returns the record it replaced. <paramref name="previousId"/> defaults to the stored identity.</summary>
    public async Task<HashEntry[]> StorePendingAsync(string next, string direction, string? previousId = null)
    {
        var state = await StateAsync();
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        var held = await dst.GetDatabase().HashGetAllAsync(key);
        await dst.GetDatabase().HashSetAsync(key,
        [
            new(StateFields.State, next), new(StateFields.Direction, direction), new(StateFields.Ep, state.Ep + 1), new(StateFields.Id, "pending" + _id),
            new(StateFields.Durable, "0"), new(StateFields.Prev, StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, previousId ?? state.Id)),
        ]);
        return held;
    }

    /// <summary>Deletes the state record, as a lost destination write would.</summary>
    public async Task DropStateAsync()
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        (await dst.GetDatabase().KeyDeleteAsync(new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group))).Should().BeTrue();
    }

    public async Task RestoreStateAsync(HashEntry[] held)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        await dst.GetDatabase().KeyDeleteAsync(key);
        await dst.GetDatabase().HashSetAsync(key, held);
    }

    /// <summary>Each node reads the state and acknowledges it.</summary>
    public async Task ApplyAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Monitor.StepAsync(Group, Ct);
            node.KeyMove.StepAcknowledgement(Group);
            if (_options.SecondGroup)
            {
                await node.KeyMove.Monitor.StepAsync(SecondGroup, Ct);
                node.KeyMove.StepAcknowledgement(SecondGroup);
            }
        }

        foreach (var node in _nodes)
        {
            (await node.Advertiser!.WriteAsync(Ct)).Should().BeTrue();
        }
    }

    /// <summary>Steps the move until the group is durable in <paramref name="target"/>, moving the clock past the waits between steps.</summary>
    public async Task<StateRecord> AdvanceAsync(string target, string direction = MoverPasses.Forward, int steps = 30)
    {
        var state = await StateAsync();
        for (var i = 0; i < steps && !At(state, target, direction); i++)
        {
            Clock.Advance(StepPause);
            // A pass stands for the drain only once every node acknowledged the state, which the driver records.
            if (state is { Durable: true, State: KeyMoveStates.Copying } && state.AllAck == state.Id)
            {
                await StepMoverAsync(InstanceMoverStepKind.Drained);
            }

            await StepAsync();
            state = await StateAsync();
        }

        At(state, target, direction).Should().BeTrue($"the move reaches {target} {direction}, but it is {state.State} {state.Direction} durable={state.Durable}: {Diagnostics()}");
        return state;
    }

    /// <summary>Steps until every node acknowledged the durable state, then runs the mover to a drain.</summary>
    public async Task DrainAsync()
    {
        var state = await StateAsync();
        for (var i = 0; i < 10 && state.AllAck != state.Id; i++)
        {
            Clock.Advance(StepPause);
            await StepAsync();
            state = await StateAsync();
        }

        await StepMoverAsync(InstanceMoverStepKind.Drained);
    }

    /// <summary>Steps the leader's mover until it reports <paramref name="kind"/>.</summary>
    public async Task StepMoverAsync(InstanceMoverStepKind kind, int steps = 20)
    {
        await LeadAsync();
        var seen = new List<string>();
        for (var i = 0; i < steps; i++)
        {
            var step = await LeaderNode.StepMoverAsync(Group, Ct);
            seen.Add($"{step?.Kind}{step?.Ended}");
            if (step?.Kind == kind)
            {
                return;
            }
        }

        var at = await TryStateAsync();
        Assert.Fail($"No {kind} mover step in {steps} at {at?.State} {at?.Direction} durable={at?.Durable} move={at?.MoveId}: {string.Join(",", seen.TakeLast(5))} {Diagnostics()}");
    }

    /// <summary>Steps the leader's mover to the end of a pass, moving the clock past every timer the steps set, at most <paramref name="timers"/>; returns them in order.</summary>
    public async Task<IReadOnlyList<TimeSpan>> StepMoverPassTimedAsync(int steps = 20, int timers = 50)
    {
        await LeadAsync();
        while (_stepTimers.Reader.TryRead(out _))
        {
            // Left by an earlier step.
        }

        Stepping.Value = true;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var timer = NextTimer();
        var waits = new List<TimeSpan>();
        try
        {
            for (var i = 0; i < steps; i++)
            {
                var step = LeaderNode.StepMoverAsync(Group, Ct);
                while (await Task.WhenAny(timer, step) == timer)
                {
                    waits.Add(await timer);
                    waits.Should().HaveCountLessThanOrEqualTo(timers, "a pass sets a bounded number of timers: {0}", string.Join(", ", waits));
                    Clock.Advance(waits[^1]);
                    timer = NextTimer();
                }

                if ((await step)?.Kind == InstanceMoverStepKind.PassEnded)
                {
                    return waits;
                }
            }
        }
        finally
        {
            await stop.CancelAsync();
        }

        throw new InvalidOperationException($"No pass ended in {steps} mover steps: {Diagnostics()}");

        Task<TimeSpan> NextTimer() => _stepTimers.Reader.ReadAsync(stop.Token).AsTask();
    }

    /// <summary>Steps the leader, moving the clock past the waits between steps, until <paramref name="done"/> holds, at most <paramref name="steps"/> times; the last step is returned either way.</summary>
    public async Task<StepOutcome?> StepUntilAsync(Func<StepOutcome?, bool> done, int steps = 10)
    {
        StepOutcome? step = null;
        for (var i = 0; i < steps; i++)
        {
            Clock.Advance(StepPause);
            step = await StepAsync();
            if (done(step))
            {
                break;
            }
        }

        return step;
    }

    /// <summary>Stores the dry run the start needs; an instance move has no dry run of its own yet, so the fleet writes the stamp.</summary>
    public async Task StampDryRunAsync()
    {
        var state = await StateAsync();
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var scripts = new MoveScripts(_options.SharedPrefix ? dst.GetDatabase().WithKeyPrefix(SourcePrefix) : dst.GetDatabase(), true, RedisFixture.GetPrimaryVersion(dst));
        var stamp = new DryRunStamp(Clock.GetUtcNow(), 1024, "ok", state.Id);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        (await scripts.FieldsAsync(key, state.Id, [(StateFields.DryRun, stamp.Encode())], [])).Should().Be(MoveScripts.Written);
    }

    /// <summary>Writes a hash of the hash cache to the source server, as the app's source connection stores it.</summary>
    public async Task WriteSourceHashAsync(string key, HashEntry[] fields)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await mux.GetDatabase().HashSetAsync($"{SourcePrefix}{LibraryPrefix}n:{HashCacheName}:{key}", fields);
    }

    /// <summary>A hash of the hash cache as the destination server holds it.</summary>
    public async Task<HashEntry[]> DestinationHashAsync(string key)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        return await mux.GetDatabase().HashGetAllAsync($"{LibraryPrefix}n:{HashCacheName}:{key}");
    }

    /// <summary>The data keys of the moved cache still on the source server.</summary>
    public async Task<IReadOnlyList<string>> SourceDataKeysAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var keys = new List<string>();
        await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: $"{SourcePrefix}{LibraryPrefix}n:{CacheName}:*"))
        {
            keys.Add(key.ToString());
        }

        return keys;
    }

    /// <summary>The move's witness, fence and checkpoint records left on either server.</summary>
    public async Task<IReadOnlyList<string>> MoveRecordsAsync()
    {
        var records = new List<string>();
        foreach (var endpoint in new[] { TwoServerFixture.Src!, TwoServerFixture.Dst! })
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
            await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: $"*{LibraryPrefix}{MoveKeyNames.Keyspace}:*"))
            {
                var name = key.ToString();
                var suffix = name[(name.IndexOf(LibraryPrefix, StringComparison.Ordinal) + LibraryPrefix.Length + MoveKeyNames.Keyspace.Length + 1)..];
                if (suffix.StartsWith("witness", StringComparison.Ordinal) || suffix.StartsWith("g:", StringComparison.Ordinal) ||
                    suffix.StartsWith("l:", StringComparison.Ordinal) || suffix.StartsWith("key:", StringComparison.Ordinal))
                {
                    records.Add(name);
                }
            }
        }

        return records;
    }

    /// <summary>The alerts the move raised, newest last, for a failure message.</summary>
    public string Diagnostics()
    {
        var alerts = string.Join(" ", _alerts.TakeLast(10).Select(alert => $"{alert.Code}({alert.Detail})"));
        return _alerts.Any(alert => alert.Detail.Contains(ForeignSourceKeys, StringComparison.Ordinal)) ? $"{alerts} foreign: {ForeignKeys()}" : alerts;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var provider in Enumerable.Reverse(_providers))
        {
            await provider.DisposeAsync();
        }

        foreach (var source in _sources)
        {
            await source.DisposeAsync();
        }

        await DeleteAsync(TwoServerFixture.Src!);
        await DeleteAsync(TwoServerFixture.Dst!);
    }

    // Every router writes the same node list, and the two-server tests run one at a time, so an entry left by an earlier test would hold the start's node list and flag checks.
    private static async Task ClearNodeListAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
        await mux.GetDatabase().KeyDeleteAsync(NodeList);
    }

    private static async Task<byte[]?> DestinationBytesAsync(string name)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        return (byte[]?)await dst.GetDatabase().StringGetAsync(name);
    }
    private static bool At(StateRecord state, string target, string direction) =>
        state.Durable && state.State == target && (target == KeyMoveStates.Off || state.Direction == direction);

    // The source keys outside this fleet, which the source inventory counts as foreign.
    private string ForeignKeys()
    {
        try
        {
            using var mux = ConnectionMultiplexer.Connect(TwoServerFixture.Src!);
            var server = mux.GetServers()[0];
            var keys = Enumerable.Range(0, SourceDatabases)
                .SelectMany(database => server.Keys(database, pageSize: 100).Select(key => (Database: database, Key: key.ToString())))
                .Where(entry => entry.Database != 0 || !entry.Key.StartsWith(SourcePrefix, StringComparison.Ordinal))
                .Take(ListedForeignKeys)
                .Select(entry => $"{entry.Database}/{entry.Key}");
            return string.Join(",", keys);
        }
        catch (RedisException error)
        {
            return error.Message;
        }
    }

    // The lease loops are stopped, so only the explicit holds below take the lease; the other nodes give it up so the leader is the one that steps.
    private void TimerCreated(TimeSpan due)
    {
        if (Stepping.Value)
        {
            _stepTimers.Writer.TryWrite(due);
        }
    }

    private async Task LeadAsync()
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            if (await LeaderNode.HoldLeaseAsync(Group))
            {
                return;
            }

            foreach (var node in _nodes.Skip(1))
            {
                await node.KeyMove!.ReleaseLeaseAsync(Group);
            }
        }

        Assert.Fail($"The leader could not hold the lease: {Diagnostics()}");
    }

    private async Task<Router> StartNodeAsync(string name)
    {
        var settings = Connection(_destinationEndpoint);
        settings[$"{Section}:KeyNamespace"] = "imer" + _id;
        settings[$"{Section}:SourceUri"] = $"urn:ime-{_id}-{name}";
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        settings[KeyMove + "ExpectedReplicasPerMaster"] = "0";
        settings[KeyMove + "Mover:StartKeysPerSecond"] = "1000000000";
        settings[KeyMove + "Mover:MaxKeysPerSecond"] = "1000000000";
        settings[KeyMove + "Mover:StartBytesPerSecond"] = "1000000000000";
        settings[KeyMove + "Mover:MaxBytesPerSecond"] = "1000000000000";
        if (_options.GlobalKeysPerSecond is { } cap)
        {
            settings[KeyMove + "Mover:GlobalKeysPerSecond"] = cap.ToString(CultureInfo.InvariantCulture);
        }

        settings[KeyMove + "AckStableWindow"] = StableWindow;
        settings[KeyMove + "NodeListStableWindow"] = StableWindow;
        settings[KeyMove + "ClockSkewBound"] = ClockSkewOff;
        settings[KeyMove + "CloseDelay"] = StableWindow;
        settings[KeyMove + "CloseConfirm"] = StableWindow;
        settings[KeyMove + "MemoryCapacityBytes"] = (1L << 30).ToString(System.Globalization.CultureInfo.InvariantCulture);
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var move = new InstanceMoveOptions
        {
            Groups = _options.SecondGroup ? [Group, SecondGroup] : [Group],
            Source = await SourceConnectorAsync(),

            // The second group never moves: only the first group follows the flag.
            StageSource = new IntFlagStageSource((group, _, _) => ValueTask.FromResult(string.Equals(group, Group, StringComparison.Ordinal) ? Volatile.Read(ref _flag) : Off)),
            ClockRegressionBound = Bound,
            SlotIndependent = true,
        };
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(Clock);
        services.AddCaching(
            configuration,
            builder => builder.AddRedisConnection().AddRedis(options =>
            {
                WithApplicationKeys(options);
                if (_options.SharedPrefix)
                {
                    options.KeyPrefix = SourcePrefix;
                }
            }).AddBroadcast());
        if (UsesLibraryKeys)
        {
            // An application that keeps library caches negotiates formats, so its node list is a hash the move must tell from data.
            services.AddSingleton(new FormatNegotiation { Advertisement = new NodeAdvertisement("library", "instance", [], new Dictionary<string, IReadOnlyList<string>>()) });
        }

        if (_options.SharedPrefix)
        {
            var destination = await ConnectionMultiplexer.ConnectAsync(_destinationEndpoint);
            _sources.Add(destination);
            services.AddSingleton<IRedisConnector>(new PrefixingConnector(destination, SourcePrefix));
        }

        services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>().AddSingleton<ICacheEventFactory, CacheEventFactory>();
        services.AddCachingRouter(
            configuration,
            router => WithHashCache(WithStringCaches(router
                .UseLibraryWhen(_ => true)
                .UseCutoverWhen(_ => true)
                .UseNodeIdentity($"ime{_id}{name}")))
                .UseInstanceMove(move, moves => WithHashAndLibraryMoves(moves.UseLibraryKeyPrefix(LibraryPrefix).OnAlert(_alerts.Enqueue).AddGroup(Group, listed: true))),
            Section);
        var provider = services.BuildServiceProvider();
        _providers.Add(provider);
        var router = (Router)provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);

        // The test steps each loop itself, so no step of the driver, the monitor, the flag poll or the lease loop runs beside its own.
        await router.KeyMove!.Runtime!.Driver!.StopAsync();
        await router.KeyMove.Monitor.StopAsync();
        await router.KeyMove.Stages.StopAsync();
        await router.KeyMove.StopLeasesAsync();
        return router;
    }

    private RouterBuilder WithStringCaches(RouterBuilder router)
    {
        foreach (var cache in _options.Caches ?? [])
        {
            router.Add(cache.Router);
        }

        // A fleet of library caches only has no router cache of its own.
        return _options.Caches is null && !_options.LibraryCacheOnly ? router.Add(new RouterCacheRegistration<Item> { Name = CacheName, Group = Group, WithoutSource = true, RedisKey = key => key }) : router;
    }

    private KeyMoveBuilder WithMoveCaches(KeyMoveBuilder moves)
    {
        foreach (var cache in _options.Caches ?? [])
        {
            moves.AddCache(cache.Move(LibraryPrefix));
        }

        return _options.Caches is null && !_options.LibraryCacheOnly ? moves.AddCache(MoveCache(CacheName)) : moves;
    }

    // The hash cache sets no MaxHashFields, so every part of the move reads the default cap.
    private RouterBuilder WithHashCache(RouterBuilder router) =>
        _options.HashCache ? router.AddHash(new RouterHashCacheRegistration<Item> { Name = HashCacheName, Group = Group, WithoutSource = true, RedisKey = key => key }) : router;

    private void WithHashMove(KeyMoveBuilder moves)
    {
        if (_options.HashCache)
        {
            moves.AddCache(MoveCache(HashCacheName));
        }
    }

    private void WithHashAndLibraryMoves(KeyMoveBuilder moves)
    {
        WithMoveCaches(moves);
        WithHashMove(moves);
        if (_options.LibraryCache || _options.LibraryCacheOnly)
        {
            moves.AddLibraryCache(LibraryDefinition, Group);
        }

        if (_options.SecondGroup)
        {
            moves.AddGroup(SecondGroup, listed: true).AddLibraryCache(SecondLibraryDefinition, SecondGroup);
        }
    }

    private async Task SeedSourceAsync(ICache<Item> cache, string name, string key, Item value)
    {
        (await cache.SetAsync(key, value, Ct)).Should().BeTrue();
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var bytes = await dst.GetDatabase().StringGetAsync(name);
        bytes.HasValue.Should().BeTrue("the factory cache wrote " + name);
        var ttl = await dst.GetDatabase().KeyTimeToLiveAsync(name);
        await src.GetDatabase().StringSetAsync(SourcePrefix + name, bytes);
        if (ttl is { } life)
        {
            await src.GetDatabase().KeyExpireAsync(SourcePrefix + name, life);
        }

        await dst.GetDatabase().KeyDeleteAsync(name);
    }

    private async Task<byte[]?> SourceBytesAsync(string name)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        return (byte[]?)await src.GetDatabase().StringGetAsync(SourcePrefix + name);
    }
    // A library cache is built by the app's factory with the library's own Redis key strategy, which the move reads the keys of; the other caches of the fleet keep their keys as the router names them.
    private void WithApplicationKeys(RedisCacheOptions options)
    {
        if (!UsesLibraryKeys)
        {
            options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
        }
    }
    private KeyMoveCacheRegistration MoveCache(string name) => new()
    {
        Name = name,
        Group = Group,
        InPlacePattern = name + ":*",
        ParseInPlaceKey = key => key,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, LibraryPrefix + "n", name),
    };

    // The app's own source connection, under its hash-tagged key prefix.
    private async Task<IRedisConnector> SourceConnectorAsync()
    {
        var mux = await ConnectionMultiplexer.ConnectAsync(_sourceEndpoint);
        _sources.Add(mux);
        return new PrefixingConnector(mux, SourcePrefix);
    }

    private Dictionary<string, string?> Connection(string endpoint) => new()
    {
        ["Caching:KeyNamespace"] = (UsesLibraryKeys ? "lib" : "ime") + _id,
        ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
        ["Caching:Connections:Redis:ConnectionString"] = endpoint,
        ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        ["Caching:Broadcast:RedisStreams:Enabled"] = "true",
        ["Caching:Broadcast:RedisPubSub:Enabled"] = "false",
        ["Caching:DefaultTopic"] = KnownTopicNames.RedisStreams,
    };

    private async Task DeleteAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        var nodes = (await mux.GetDatabase().HashKeysAsync(NodeList)).Where(field => field.ToString().Contains(_id, StringComparison.Ordinal)).ToArray();
        await mux.GetDatabase().HashDeleteAsync(NodeList, nodes);
        var server = mux.GetServers()[0];
        var keys = new List<RedisKey>();
        await foreach (var key in server.KeysAsync(pattern: $"*{_id}*"))
        {
            keys.Add(key);
        }

        if (keys.Count > 0)
        {
            await mux.GetDatabase().KeyDeleteAsync([.. keys]);
        }

        await mux.GetServers()[0].ExecuteAsync(Acl, "DELUSER", User);
    }

    // A server without scripts: this fleet's user on it may run neither scripts nor WAIT.
    private async Task<string> WithoutScriptsAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ExecuteAsync(Acl, "SETUSER", User, "on", ">" + UserPassword, "~*", "&*", "+@all", "-@scripting", "-wait");
        return $"{endpoint},user={User},password={UserPassword}";
    }

    /// <summary>How the earlier format move is left on the source; by default as a finished one leaves it.</summary>
    internal sealed record FinishedFormatMove(string ClaimStatus = ClaimGrammar.Closed, string? StateId = null, bool Swept = true, string ControlState = KeyMoveStates.Done);

    /// <summary>A routed string cache and, given the fleet's library key prefix, its move registration.</summary>
    internal sealed record FleetCache(RouterCacheRegistration<Item> Router, Func<string, KeyMoveCacheRegistration> Move);

    /// <summary>How the fleet is built.</summary>
    internal sealed record FleetOptions
    {
        public int Nodes { get; init; } = 2;

        /// <summary>Whether the fleet sends the first-enable event when it starts.</summary>
        public bool Enable { get; init; } = true;

        /// <summary>The source runs no scripts and no WAIT for this fleet's connections.</summary>
        public bool SourceWithoutScripts { get; init; }

        /// <summary>The destination runs no scripts and no WAIT for this fleet's connections.</summary>
        public bool DestinationWithoutScripts { get; init; }

        /// <summary>The source connector prefix carries no hash tag.</summary>
        public bool UntaggedSource { get; init; }

        /// <summary>Both connectors carry the app's own untagged prefix, as an app that keeps one key prefix on both servers has it.</summary>
        public bool SharedPrefix { get; init; }

        /// <summary>The routed string caches with their move registrations, in place of the default one; null keeps the default.</summary>
        public IReadOnlyList<FleetCache>? Caches { get; init; }

        /// <summary>Also registers a hash cache with no field cap of its own.</summary>
        public bool HashCache { get; init; }

        /// <summary>Also registers the library cache definition, which the app's factory builds its cache from.</summary>
        /// <summary>The app builds library caches but the move registers none.</summary>
        public bool LibraryApplication { get; init; }

        public bool LibraryCache { get; init; }

        /// <summary>A second group that holds a library cache with a prefix apart from the first one's, and never moves.</summary>
        public bool SecondGroup { get; init; }

        /// <summary>Registers the library cache definition and no router cache at all, so the move holds nothing else.</summary>
        public bool LibraryCacheOnly { get; init; }

        /// <summary>The node cap of the mover rate in keys a second; null leaves it off.</summary>
        public double? GlobalKeysPerSecond { get; init; }
    }
}