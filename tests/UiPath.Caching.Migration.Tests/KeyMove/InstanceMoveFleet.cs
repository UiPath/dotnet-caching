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
using UiPath.Caching.Queue.Config;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Routers on two real servers that move one group from the source to the destination through UseInstanceMove.</summary>
internal sealed class InstanceMoveFleet : IAsyncDisposable
{
    public const string NodeList = "caching:nodes";
    public const string Group = "g1";
    public const string SecondGroup = "g2";
    public const string CacheName = "items";
    public const string ThirdGroup = "g3";
    public const string SecondCacheName = "orders";
    public const string HashCacheName = "fields";
    public const string LocalCacheName = "local";
    public const string FactoryCacheName = "units";

    /// <summary>The flag of a group that does not move.</summary>
    public const int Off = 2;

    /// <summary>For a connection that only reads the time, so that a busy machine does not end the test.</summary>
    internal const string PatientClock = ",asyncTimeout=60000";

    private const string Section = "RouterCaching";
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
    private const string OtherClaim = "im:other";
    private const int DoneFlag = 5;

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan ServerWait = TimeSpan.FromSeconds(60);

    // Past the stable windows in one step and well inside the lease, so the leader keeps it; the lowered flag's hold takes a few steps.
    private static readonly TimeSpan StepPause = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ClockTick = TimeSpan.FromMilliseconds(5);

    // Marks the flow of a timed mover step, so the timers it sets are told apart from those of the fleet's background loops.
    private static readonly AsyncLocal<bool> Stepping = new();

    // Marks the flow of the leader's step, so the clock reads of the other nodes and the background loops never cut it.
    private static readonly AsyncLocal<bool> Leading = new();

    private readonly string _id = Guid.NewGuid().ToString("N")[..8];

    private readonly List<ServiceProvider> _providers = [];
    private readonly List<Router> _nodes = [];
    private readonly List<ConnectionMultiplexer> _sources = [];
    private readonly ConcurrentQueue<KeyMoveAlert> _alerts = new();
    private readonly FleetOptions _options;
    private readonly bool _marked;
    private readonly System.Threading.Channels.Channel<TimeSpan> _stepTimers = System.Threading.Channels.Channel.CreateUnbounded<TimeSpan>();
    private readonly ConcurrentDictionary<string, int> _flags = new(StringComparer.Ordinal);
    private RedisKey[] _filler = [];
    private string _sourceEndpoint = string.Empty;
    private string _destinationEndpoint = string.Empty;

    private InstanceMoveFleet(FleetOptions options, bool marked, DateTimeOffset now)
    {
        _options = options;
        _marked = marked;
        Clock = new ManualTimeProvider(now, TimerCreated);
    }

    /// <summary>Where a step is cut: its state pending with no commit marker, its exit entered on the kept side with no marker, or its control records committed and its state not.</summary>
    internal enum CommitCut
    {
        Pending,
        ExitEntered,
        HalfCommitted,
    }

    /// <summary>The definition the app's factory builds its factory cache from.</summary>
    public static CacheDefinition<Item> FactoryCacheDefinition => CacheDefinition.Create<Item>(FactoryCacheName, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("lc"));

    public ManualTimeProvider Clock { get; }

    /// <summary>Runs each jump of the clock between two steps of a durable state, so a test can let its writes end first: a write gives up after as much time as one jump takes. Null jumps at once.</summary>
    public Func<Action, Task>? Jumps { get; set; }

    /// <summary>The group the calls of the fleet move and read; the other one keeps its stage and flag.</summary>
    public string Moving { get; set; } = Group;

    /// <summary>How long the cache named <see cref="LocalCacheName"/> keeps a local copy; zero when the fleet has none.</summary>
    public TimeSpan LocalCap => _options.LocalCap;

    public IReadOnlyCollection<KeyMoveAlert> Alerts => _alerts;

    public Router Leader => _nodes[0];

    public IKeyMoveOperations Operations => OperationsOf(0);

    // The control records carry the library prefix, so each fleet has its own and leaves no record another fleet reads.
    public string LibraryPrefix => $"lib{_id}:";

    /// <summary>The key prefix of the app's connector on the source, and with <see cref="FleetOptions.SharedPrefix"/> on the destination too.</summary>
    public string SourcePrefix => _options switch
    {
        { SharedPrefix: true } => $"app{_id}:",
        { UntaggedSource: true } => $"s{_id}:",
        _ => $"{{s{_id}}}:",
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IReadOnlyList<string> Groups => _options.Groups ?? (_options.TwoGroups ? [Group, SecondGroup] : [Group]);

    private KeyMoveNode LeaderNode => Leader.KeyMove!;

    private string User => "ime" + _id;

    private string App => "ime" + _id;

    public static FleetCache StringCache(string name, bool durable = false, TimeSpan localCap = default, bool noOrigin = false, string group = Group, ISourceCache<Item>? source = null) => new(
        new RouterCacheRegistration<Item> { Name = name, Group = group, Source = source, WithoutSource = source is null, RedisKey = key => key, LocalCap = localCap },
        libraryPrefix => MoveCache(name, libraryPrefix, durable, noOrigin, group));

    public static async Task ClearNodeListAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
        await mux.GetDatabase().KeyDeleteAsync(NodeList);
    }

    /// <summary>Writes the server's data to its disk, which is what it keeps through <see cref="LoseUnsavedWritesAsync"/>.</summary>
    public static async Task SaveAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ExecuteAsync("SAVE");
    }

    public static Task UntilAsync(Func<Task<bool>> reached, string what) => UntilAsync(_ => reached(), what);

    // A try that reaches the server waits on its answer, so the loop needs no pause; the bound ends a wait for a server that never gets there.
    public static async Task UntilAsync(Func<CancellationToken, Task<bool>> reached, string what)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(ServerWait);
        Exception? last = null;
        while (!bound.IsCancellationRequested)
        {
            try
            {
                if (await reached(bound.Token))
                {
                    return;
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException || (ex is OperationCanceledException && !Ct.IsCancellationRequested))
            {
                last = ex;
            }

            // A connection that is down answers at once, so its reconnect gets a turn before the next try.
            await Task.Yield();
        }

        Assert.Fail($"Timed out until {what}: {last?.Message}");
    }

    /// <summary>Turns the append-only file of a server that has one off or on. While it is off, the server keeps through <see cref="LoseUnsavedWritesAsync"/> what it had before, and it starts again with the file on.</summary>
    public static async Task AppendOnlyAsync(string endpoint, bool on)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ConfigSetAsync("appendonly", on ? "yes" : "no");
    }

    /// <summary>How many WAIT commands the server has run.</summary>
    public static async Task<long> WaitCallsAsync(string endpoint)
    {
        var stats = await InfoAsync(endpoint, "commandstats", "cmdstat_wait");
        return stats is null ? 0 : long.Parse(stats.Split(',')[0].Split('=')[1], CultureInfo.InvariantCulture);
    }

    /// <summary>Crashes the server and waits until it answers again, with the data it last saved and a new run id.</summary>
    public static async Task LoseUnsavedWritesAsync(string endpoint)
    {
        var before = await RunIdAsync(endpoint);
        await using (var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true"))
        {
            try
            {
                await mux.GetServers()[0].ExecuteAsync("DEBUG", "CRASH-AND-RECOVER", "0");
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // The crash drops the connection before any reply.
            }
        }

        await UntilAsync(async () => await RunIdAsync(endpoint) != before, $"{endpoint} comes back with a new run id");
    }

    /// <summary>Makes the one replica of the server a primary of its own; returns how to attach it again.</summary>
    public static async Task<Func<Task>> DetachReplicaAsync(string primary)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(primary + ",allowAdmin=true");
        var server = mux.GetServers()[0];
        var replica = ((Role.Master)await server.RoleAsync()).Replicas.Should().ContainSingle().Which;
        var endpoint = $"{replica.Ip}:{replica.Port}";
        var port = primary[(primary.LastIndexOf(':') + 1)..];
        await SendAsync(endpoint, "REPLICAOF", "NO", "ONE");
        return async () =>
        {
            await SendAsync(endpoint, "REPLICAOF", replica.Ip, port);
            await UntilAsync(async () => (await InfoAsync(endpoint, "replication", "master_link_status")) == "up", $"{endpoint} links to {primary} again");
        };
    }

    /// <summary>The address of the one replica of the server.</summary>
    public static async Task<string> ReplicaOfAsync(string primary)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(primary + ",allowAdmin=true");
        var replica = ((Role.Master)await mux.GetServers()[0].RoleAsync()).Replicas.Should().ContainSingle().Which;
        return $"{replica.Ip}:{replica.Port}";
    }

    /// <summary>Makes the server what clients see after a failover to its detached replica: another process with the data that replica has, and no replica.</summary>
    public static async Task FailOverToAsync(string primary, string detached)
    {
        var port = detached.LastIndexOf(':');
        await SendAsync(primary, "REPLICAOF", detached[..port], detached[(port + 1)..]);
        await UntilAsync(async () => await InfoAsync(primary, "replication", "master_link_status") == "up", $"{primary} has the data of {detached}");

        // The new process loads the append-only file, which holds that data only once it was rewritten after the sync.
        await UntilAsync(
            async () => await InfoAsync(primary, "persistence", "aof_rewrite_in_progress") == "0" && await InfoAsync(primary, "persistence", "aof_rewrite_scheduled") == "0",
            $"{primary} wrote that data to its file");
        await LoseUnsavedWritesAsync(primary);
        (await InfoAsync(primary, "replication", "role")).Should().Be("master");
    }

    public static async Task<InstanceMoveFleet> StartAsync(TwoServerFixture fixture, FleetOptions? options = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        Assert.SkipWhen(fixture.Marked && options is { SourceWithoutScripts: true } or { DestinationWithoutScripts: true }, "The raise of the mark is a script.");
        if (options is { SourceWithoutScripts: true })
        {
            EvidenceRun.StrongOnly("the mark of a server needs scripts, so no group is enrolled next to one that runs none.");
        }

        using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var fleet = new InstanceMoveFleet(options ?? new FleetOptions(), fixture.Marked, await KeyMoveKit.ServerTimeAsync(dst.GetDatabase()));
        try
        {
            await ClearNodeListAsync(TwoServerFixture.Src!);
            await ClearNodeListAsync(TwoServerFixture.Dst!);
            fleet._sourceEndpoint = fleet._options.SourceWithoutScripts ? await fleet.WithoutScriptsAsync(TwoServerFixture.Src!) : TwoServerFixture.Src!;
            fleet._sourceEndpoint = fleet._options.SourceWithoutRole ? await fleet.WithoutRoleAsync(TwoServerFixture.Src!) : fleet._sourceEndpoint;
            fleet._sourceEndpoint = fleet._options.SourceWithoutWait ? await fleet.WithoutWaitAsync(TwoServerFixture.Src!) : fleet._sourceEndpoint;
            fleet._destinationEndpoint = fleet._options.DestinationWithoutScripts ? await fleet.WithoutScriptsAsync(TwoServerFixture.Dst!) : TwoServerFixture.Dst!;
            fleet._destinationEndpoint = fleet._options.DestinationWithoutRole ? await fleet.WithoutRoleAsync(TwoServerFixture.Dst!) : fleet._destinationEndpoint;
            fleet._destinationEndpoint = fleet._options.DestinationWithoutWait ? await fleet.WithoutWaitAsync(TwoServerFixture.Dst!) : fleet._destinationEndpoint;
            for (var i = 0; i < fleet._options.Nodes; i++)
            {
                fleet._nodes.Add(await fleet.StartNodeAsync("n" + i));
            }

            if (fleet._options.Enable)
            {
                foreach (var group in fleet.Groups.Reverse())
                {
                    fleet.Moving = group;
                    (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());
                    await fleet.RecordClosedFormatMoveAsync();
                }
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
        await ReleaseLeaseAsync();
        var result = await LeaderNode.Runtime!.Store.EnableInstanceMoveAsync(Moving, Ct);
        await ApplyAsync();
        return result;
    }

    /// <summary>Records the group's earlier format move as closed at its last stage, as the app's own format move leaves it; the instance move starts only after one.</summary>
    public async Task RecordClosedFormatMoveAsync()
    {
        var (db, key) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        await db.HashSetAsync(key, FormatMoveField + Moving, $"{ClaimGrammar.Closed}|{Guid.NewGuid():N}|rt|1:{KeyMoveStates.Done}");
    }

    /// <summary>Leaves the group's earlier format move on the source as it ends: its state under no prefix, its claim field and its control record.</summary>
    public async Task LeaveFinishedFormatMoveAsync(FinishedFormatMove move)
    {
        var id = "fmt" + _id;
        var token = Guid.NewGuid().ToString("N");
        var stateId = move.StateId ?? id;
        var caches = StateRecord.EncodeCaches(_options.HashCache ? [CacheName, HashCacheName] : [CacheName]);
        await using var src = await ConnectionMultiplexer.ConnectAsync(_sourceEndpoint);
        var db = src.GetDatabase().WithKeyPrefix(SourcePrefix);
        var names = new MoveKeyNames(SourcePrefix, LibraryPrefix, cluster: false);
        await db.HashSetAsync(
            names.State(Moving),
            [
                new(StateFields.State, KeyMoveStates.Done), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.Ep, 3), new(StateFields.Id, stateId),
                new(StateFields.Durable, "1"), new(StateFields.NPop, 0), new(StateFields.Swept, move.Swept ? stateId : string.Empty), new(StateFields.Claim, token),
                .. move.Managed ? [new HashEntry(StateFields.Caches, caches), new HashEntry(StateFields.CacheSet, StateRecord.HashOfCaches(caches))] : Array.Empty<HashEntry>(),
            ]);
        await db.HashSetAsync(names.Claim(App), FormatMoveField + Moving, $"{move.ClaimStatus}|{token}|rt|1:{KeyMoveStates.Done}");
        var (_, control) = names.ControlRecords(Moving)[0];
        await db.HashSetAsync(control, [new(StateFields.Ep, 3), new(StateFields.Id, id), new(StateFields.State, move.ControlState), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, 0)]);
    }

    /// <summary>The replica mode stored for the side, or null when none is.</summary>
    public async Task<string?> ReplicaModeAsync(RecordSide side)
    {
        var placement = LeaderNode.InstanceParts!.Placement;
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        return (string?)await dst.GetDatabase().StringGetAsync(placement.Names(RecordSide.Dst).ReplicaMode(placement.App, SideCapabilities.Label(side)));
    }

    /// <summary>Waits until the connections the app's caches and the move's source use answer again.</summary>
    public async Task ReconnectAsync()
    {
        var connections = _sources.Cast<IConnectionMultiplexer>().Concat(_providers.Select(provider => provider.GetRequiredService<IRedisConnector>().Database.Multiplexer));
        foreach (var connection in connections)
        {
            await UntilAsync(async () => await connection.GetDatabase().PingAsync() >= TimeSpan.Zero, "the connection answers");
        }

        // A node reads the generations over connections of its own, and one that is still down holds the move in real time while the test clock runs.
        foreach (var node in _nodes)
        {
            var owned = node.KeyMove!.InstanceParts!.Connections;
            IGenerationSource generations = new GenerationReader(side => owned.Barrier(side).Multiplexer);
            await UntilAsync(async bound => await generations.ReadPairAsync(bound) is not null, "the node reads the generation of both sides");
        }
    }

    /// <summary>Raises the mark of each side until <paramref name="work"/> ends, as the ticker of a running node does: the marks go by the clock of the servers, which this fleet does not move.</summary>
    public async Task WhileMarkedAsync(Task work)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src! + ",allowAdmin=true");
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst! + ",allowAdmin=true");
        var marks = new MoveMarks(side => side == RecordSide.Src ? src.GetDatabase().WithKeyPrefix(SourcePrefix) : dst.GetDatabase(), MoveKeyNames.MarkOf(LibraryPrefix), "raises", Clock).Generations;

        // One loop per side, so a server that is down does not hold up the mark of the other.
        await Task.WhenAll(RaiseAsync(RecordSide.Src), RaiseAsync(RecordSide.Dst));
        await work;

        async Task RaiseAsync(RecordSide side)
        {
            while (!work.IsCompleted)
            {
                _ = await marks.ReadAsync(side, Ct);
            }
        }
    }

    public IKeyMoveOperations OperationsOf(int node) => _providers[node].GetRequiredService<IKeyMoveOperations>();

    public EvidenceMode EvidenceOf(int node) => _nodes[node].KeyMove!.Evidence;

    public ICache<Item> Cache(int node) => _nodes[node].Get<Item>(CacheName);

    public ICache<Item> Cache(int node, string name) => _nodes[node].Get<Item>(name);

    /// <summary>The set cache of <see cref="FleetOptions.SetCaches"/> of that name on <paramref name="node"/>.</summary>
    public ISetCache Set(int node, string name) => _nodes[node].GetSet(name);

    /// <summary>The hash cache of <see cref="FleetOptions.HashCache"/> on <paramref name="node"/>.</summary>
    public IHashCache<Item> HashCache(int node) => _nodes[node].GetHash<Item>(HashCacheName);

    /// <summary>The state <paramref name="node"/> acts under.</summary>
    public StateRecord? Followed(int node) => _nodes[node].KeyMove!.Monitor.FollowedState(Moving);

    /// <summary>What <paramref name="node"/> writes the caches of the move with.</summary>
    public InstanceWriter WriterOf(int node) => _nodes[node].Library!.InstanceMoves!(Moving)!.Writer;

    /// <summary>Moves the clock at the pace of a server's until <paramref name="work"/> ends, for writes that wait on the clock for a state.</summary>
    public async Task WithRunningClockAsync(Task work)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst! + PatientClock);
        var last = await KeyMoveKit.ServerTimeAsync(mux.GetDatabase());
        while (!work.IsCompleted)
        {
            var now = await KeyMoveKit.ServerTimeAsync(mux.GetDatabase());
            if (now - last >= ClockTick)
            {
                Clock.Advance(now - last);
                last = now;
            }
        }

        await work;
    }

    /// <summary>The cache the app's factory builds on <paramref name="node"/> from the cache definition; it reads and writes the destination.</summary>
    public ICache<Item> FactoryCache(int node) => _providers[node].GetRequiredService<ICacheFactory>().CreateCacheFrom(FactoryCacheDefinition);

    /// <summary>The key of <paramref name="key"/> in the factory cache as Redis holds it, without a connector prefix: the default key casing lowers it.</summary>
    public string FactoryCacheKey(string key) => $"ime{_id}:s:lc:{key.ToLowerInvariant()}";

    /// <summary>Copies the bytes the factory wrote for <paramref name="key"/> to the source, under the source connector prefix, and keeps the destination copy only when asked.</summary>
    public async Task SeedFactoryCacheSourceAsync(string key, Item value, bool keepOnDestination)
    {
        (await FactoryCache(0).SetAsync(key, value, Ct)).Should().BeTrue();
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var bytes = await dst.GetDatabase().StringGetAsync(FactoryCacheKey(key));
        bytes.HasValue.Should().BeTrue("the factory cache wrote " + FactoryCacheKey(key));
        await src.GetDatabase().StringSetAsync(SourcePrefix + FactoryCacheKey(key), bytes);
        if (!keepOnDestination)
        {
            await dst.GetDatabase().KeyDeleteAsync(FactoryCacheKey(key));
        }
    }

    /// <summary>Writes bytes under a factory cache key on the source, as an app still on the source writes them.</summary>
    public async Task WriteSourceFactoryCacheAsync(string key, byte[] bytes)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await src.GetDatabase().StringSetAsync(SourcePrefix + FactoryCacheKey(key), bytes);
    }

    public async Task<byte[]?> SourceFactoryCacheBytesAsync(string key)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        return (byte[]?)await src.GetDatabase().StringGetAsync(SourcePrefix + FactoryCacheKey(key));
    }

    public async Task<byte[]?> DestinationFactoryCacheBytesAsync(string key)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        return (byte[]?)await dst.GetDatabase().StringGetAsync(FactoryCacheKey(key));
    }

    public Task<StateRecord?> TryStateAsync() => LeaderNode.Runtime!.Store.ReadAsync(Moving, Ct);

    public async Task<StateRecord> StateAsync() =>
        await LeaderNode.Runtime!.Store.ReadAsync(Moving, Ct) ?? throw new InvalidOperationException("The state record is absent.");

    /// <summary>Sets the stage flag every node reads, and has each node read it.</summary>
    public async Task SetFlagAsync(int stage)
    {
        _flags[Moving] = stage;
        await ReadFlagsAsync();

        await ApplyAsync();
    }

    /// <summary>One step of the leader's driver after every node applied the state and wrote its entry.</summary>
    public async Task<StepOutcome?> StepAsync()
    {
        await ReadFlagsAsync();

        await ApplyAsync();
        await LeadAsync();
        var step = await LeaderNode.StepDriverAsync(Moving, Ct);
        await ApplyAsync();
        return step;
    }

    /// <summary>Steps the leader's driver once, without the nodes reading the state it wrote.</summary>
    public async Task StepLeaderAsync()
    {
        await ReadFlagsAsync();

        await LeadAsync();
        await LeaderNode.StepDriverAsync(Moving, Ct);
    }

    /// <summary>Removes the leader's entry from the node list of both instances, as a server that lost it does; its next write brings it back.</summary>
    public async Task LoseLeaderEntryAsync()
    {
        var field = Leader.Advertiser!.Field;
        await Leader.Advertiser.Mirror!.RemoveAsync(field, Ct);
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        (await dst.GetDatabase().HashDeleteAsync((_options.SharedPrefix ? SourcePrefix : string.Empty) + NodeList, field)).Should().BeTrue();
    }

    /// <summary>Each node reads the state without acknowledging it, so its gate stays where it was.</summary>
    public async Task ReadStateAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.Monitor.StepAsync(Moving, Ct);
        }
    }

    /// <summary>How long ago the node last read the state.</summary>
    public TimeSpan? SinceStateRead(int node) => _nodes[node].KeyMove!.Monitor.SnapshotAge();

    /// <summary>Sets the commit marker of the state record alone. Without it the record is as a node reads it halfway through a commit, when the control records have theirs.</summary>
    public async Task StoreDurableAsync(bool durable)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await dst.GetDatabase().HashSetAsync(new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Moving), StateFields.Durable, durable ? "1" : "0");
    }

    /// <summary>Stores a pending form of the next state, as a transition writes it before its control records commit; returns the record it replaced. <paramref name="previousId"/> defaults to the stored identity.</summary>
    public async Task<HashEntry[]> StorePendingAsync(string next, string direction, string? previousId = null)
    {
        var state = await StateAsync();
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Moving);
        var held = await dst.GetDatabase().HashGetAllAsync(key);
        await dst.GetDatabase().HashSetAsync(key,
        [
            new(StateFields.State, next), new(StateFields.Direction, direction), new(StateFields.Ep, state.Ep + 1), new(StateFields.Id, "pending" + _id),
            new(StateFields.Durable, "0"), new(StateFields.Prev, StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, previousId ?? state.Id)),
        ]);
        return held;
    }

    /// <summary>The group's control record on one of the two servers, with the database that adds the key prefix of that server.</summary>
    public (IDatabase Db, RedisKey Key) ControlRecord(RecordSide side)
    {
        var placement = LeaderNode.InstanceParts!.Placement;
        return (placement.Claim(side).Db, placement.Control(side, Moving).Should().ContainSingle().Which.Key);
    }

    /// <summary>Has each node give the leader lease up, so that any of them can take it.</summary>
    public async Task ReleaseLeaseAsync()
    {
        foreach (var node in _nodes)
        {
            await node.KeyMove!.ReleaseLeaseAsync(Moving);
        }
    }

    /// <summary>Deletes the state record, as a lost destination write would.</summary>
    public async Task DropStateAsync()
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        (await dst.GetDatabase().KeyDeleteAsync(new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Moving))).Should().BeTrue();
    }

    /// <summary>The state record as it stands, for <see cref="RestoreStateAsync"/>.</summary>
    public async Task<HashEntry[]> CopyStateAsync()
    {
        var (destination, key) = LeaderNode.InstanceParts!.Placement.State(Moving);
        return await destination.HashGetAllAsync(key);
    }

    public async Task RestoreStateAsync(HashEntry[] held)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Moving);
        await dst.GetDatabase().KeyDeleteAsync(key);
        await dst.GetDatabase().HashSetAsync(key, held);
    }

    /// <summary>Each node reads the state and acknowledges it.</summary>
    public async Task ApplyAsync()
    {
        foreach (var (node, group) in _nodes.SelectMany(_ => Groups, (node, group) => (node, group)))
        {
            await node.KeyMove!.Monitor.StepAsync(group, Ct);
            node.KeyMove.StepAcknowledgement(group);
        }

        foreach (var node in _nodes)
        {
            await WriteEntryAsync(node);
        }
    }

    /// <summary>Leaves each key of the group as a failover of the source leaves one whose last write it lost: the destination witnessed a token that the source does not hold.</summary>
    public async Task LoseSourceWritesAsync()
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var names = LeaderNode.InstanceParts!.Placement.Names(RecordSide.Dst);
        var records = dst.GetDatabase().WithKeyPrefix(PrefixOf(RecordSide.Dst));
        var lost = 0;
        foreach (var slot in names.SlotSet())
        {
            foreach (var logical in await records.SetMembersAsync(names.WitnessIndex(Moving, slot)))
            {
                await records.SetAddAsync(names.WitnessRecords(RecordSide.Dst, Moving, logical.ToString()).PeerWitnesses, "lost");
                lost++;
            }
        }

        lost.Should().BeGreaterThan(0, "the group has witnessed keys");
    }

    /// <summary>Moves the clock while a step of the leader runs: the leader keeps its lease, and every node reads its flag, applies the state and writes its entry.</summary>
    public async Task PassAsync(TimeSpan by)
    {
        await LeadAsync();
        await ReadFlagsAsync();
        await ApplyAsync();
        Clock.Advance(by);
    }

    /// <summary>Steps the leader until a new transition reaches <paramref name="at"/>, and runs <paramref name="cut"/> there, inside the step.</summary>
    public async Task<StateRecord> CutCommitAsync(string target, Action cut, int steps = 30, CommitCut at = CommitCut.HalfCommitted)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var placement = LeaderNode.InstanceParts!.Placement;
        var destination = placement.Control(RecordSide.Dst, Moving).Should().ContainSingle().Which.Key;
        var source = placement.Control(RecordSide.Src, Moving).Should().ContainSingle().Which.Key.Prepend(SourcePrefix);
        var stateKey = placement.State(Moving).Key;
        StateRecord? stuck = null;

        void Look() => LookFrom(() => Clock.BeforeNextRead(Look));

        // A step may read no wall clock while its state is pending, but it takes the time before it writes a control record.
        void LookAtTimestamp() => LookFrom(() => Clock.BeforeNextTimestamp(LookAtTimestamp));

        void LookFrom(Action again)
        {
            if (Volatile.Read(ref stuck) is not null)
            {
                return;
            }

            if (!Leading.Value || Reached() is not { } found)
            {
                again();
            }
            else if (Interlocked.CompareExchange(ref stuck, found, null) is null)
            {
                cut();
            }
        }

        StateRecord? Reached() => at switch
        {
            CommitCut.Pending => Unmarked(),
            CommitCut.ExitEntered => Unmarked() is { } entered && dst.GetDatabase().HashGet(destination, StateFields.Id) == entered.Id ? entered : null,
            _ => HalfCommitted(),
        };

        // The step reads the clock before each write, so the connections of the look are its own and it can wait on them.
        StateRecord? HalfCommitted()
        {
            var state = StateRecord.Parse(dst.GetDatabase().HashGetAll(stateKey));
            return state is { Durable: false } && state.State == target && Committed(dst, destination, state) && Committed(src, source, state) ? state : null;
        }

        StateRecord? Unmarked() =>
            StateRecord.Parse(dst.GetDatabase().HashGetAll(stateKey)) is { Durable: false, HasBegunCommit: false } state && state.State == target ? state : null;

        static bool Committed(ConnectionMultiplexer mux, RedisKey control, StateRecord state) =>
            mux.GetDatabase().HashGet(control, [StateFields.Id, StateFields.Durable]) is [var id, var durable] && id == state.Id && durable == "1";

        for (var i = 0; i < steps && stuck is null; i++)
        {
            var state = await StateAsync();
            await JumpAsync(state, _options.StepPause ?? StepPause);
            await DrainWhileCopyingAsync(state);
            Clock.BeforeNextRead(Look);
            if (at == CommitCut.Pending)
            {
                Clock.BeforeNextTimestamp(LookAtTimestamp);
            }

            Leading.Value = true;
            try
            {
                await StepAsync();
            }
            catch (LeaderStoppedException)
            {
                // The cut stopped the leader.
            }
            finally
            {
                Leading.Value = false;
                Clock.BeforeNextRead(() => { });
                Clock.BeforeNextTimestamp(() => { });
            }
        }

        stuck.Should().NotBeNull($"the move commits the control records of {target}: {Diagnostics()}");
        return stuck!;
    }

    /// <summary>Stops the leader for good and takes it out of the node list; the next node leads from here on.</summary>
    public async Task StopLeaderAsync()
    {
        // Its lease would run out on the clock of the server, which the fleet does not move.
        await ReleaseLeaseAsync();
        await _providers[0].DisposeAsync();
        _providers.RemoveAt(0);
        _nodes.RemoveAt(0);
        await ClearNodeListAsync(TwoServerFixture.Src!);
        await ClearNodeListAsync(TwoServerFixture.Dst!);
        await ApplyAsync();
    }

    /// <summary>Starts one node more, last in the list; the first one leads.</summary>
    public async Task AddNodeAsync()
    {
        var node = await StartNodeAsync("n" + _nodes.Count);
        _nodes.Add(node);
    }

    /// <summary>The pick of a process that has not built its container yet.</summary>
    public async Task<MoveModePick> PickAsync(string name) =>
        await PickModeAsync(KeyMoveConfiguration(name), await SourceConnectorAsync(), new ManualTimeProvider(Clock.GetUtcNow()));

    /// <summary>Waits until the node list on the source holds what <paramref name="reached"/> asks for, and returns its names.</summary>
    public async Task<IReadOnlyList<string>> SourceNodesAsync(Func<IReadOnlyList<string>, bool> reached)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        IReadOnlyList<string> names = [];
        await UntilAsync(
            async () =>
            {
                names = [.. (await src.GetDatabase().HashKeysAsync(SourcePrefix + NodeList)).Select(name => name.ToString())];
                return reached(names);
            },
            "the node list on the source");
        return names;
    }

    /// <summary>Starts a process of the app whose router still runs the key moves on the source, with the pick it made there; <paramref name="picked"/> runs between the pick and the router. It is not one of the fleet's nodes.</summary>
    public async Task<KeyMoveProcess> StartKeyMoveProcessAsync(string name, Func<Task> picked)
    {
        var configuration = KeyMoveConfiguration(name);
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var source = await SourceConnectorAsync();
        var pick = await PickModeAsync(configuration, source, clock);
        pick.Mode.Should().Be(MoveMode.KeyMove);
        await picked();
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis(options =>
        {
            options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
            options.KeyPrefix = SourcePrefix;
        }).AddBroadcast());
        services.AddSingleton(source);
        services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>().AddSingleton<ICacheEventFactory, CacheEventFactory>();
        services.AddCachingRouter(
            configuration,
            router => WithHashCache(WithStringCaches(router.UseLibraryWhen(_ => true).UseCutoverWhen(_ => true)))
                .UseMoveModePick(pick)
                .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(DoneFlag)), moves => WithHashMove(WithMoveCaches(moves.UseLibraryKeyPrefix(LibraryPrefix).AddGroup(Group, listed: true)))),
            Section);
        var provider = services.BuildServiceProvider();
        var process = new KeyMoveProcess(provider, pick);
        try
        {
            await RouterTestBase.WaitForLibraryAsync(process.Router, Ct);

            // As for a node of the fleet, the test steps each loop itself.
            await process.Router.KeyMove!.Runtime!.Driver!.StopAsync();
            await process.Router.KeyMove.Monitor.StopAsync();
            await process.Router.KeyMove.Stages.StopAsync();
            await process.Router.KeyMove.StopLeasesAsync();

            // The loop may have ended before its first read of the state, and with none the process refuses its writes.
            await process.ApplyAsync();
            return process;
        }
        catch
        {
            await process.DisposeAsync();
            throw;
        }
    }

    /// <summary>Starts one node more, second in the list, so the load of a test uses it.</summary>
    public async Task<KeyMoveNode> JoinAsync()
    {
        var node = await StartNodeAsync("j" + _nodes.Count);
        _nodes.Insert(1, node);
        _providers.Insert(1, _providers[^1]);
        _providers.RemoveAt(_providers.Count - 1);
        return node.KeyMove!;
    }

    /// <summary>Stops every node and starts as many new ones, which know nothing of the group; the entries of the old ones are gone.</summary>
    public async Task RestartAllAsync()
    {
        var count = _nodes.Count;
        foreach (var provider in _providers)
        {
            await provider.DisposeAsync();
        }

        _providers.Clear();
        _nodes.Clear();
        await ClearNodeListAsync(TwoServerFixture.Src!);
        await ClearNodeListAsync(TwoServerFixture.Dst!);
        for (var i = 0; i < count; i++)
        {
            _nodes.Add(await StartNodeAsync("a" + i));
        }
    }

    /// <summary>Steps the move until the group is durable in <paramref name="target"/>, moving the clock past the waits between steps.</summary>
    public async Task<StateRecord> AdvanceAsync(string target, string direction = MoverPasses.Forward, int steps = 30)
    {
        var state = await StateAsync();
        for (var i = 0; i < steps && !At(state, target, direction); i++)
        {
            var pause = _options.StepPause ?? StepPause;
            await JumpAsync(state, state.Durable ? pause : _options.PendingPause ?? pause);
            await DrainWhileCopyingAsync(state);
            await StepAsync();
            state = await StateAsync();
        }

        At(state, target, direction).Should().BeTrue($"the move reaches {target} {direction}, but it is {state.State} {state.Direction} durable={state.Durable} hold={state.HoldAuto}: {Diagnostics()}");
        return state;
    }

    /// <summary>Steps until every node acknowledged the durable state, then runs the mover to a drain.</summary>
    public async Task DrainAsync()
    {
        var state = await StateAsync();
        for (var i = 0; i < 10 && state.AllAck != state.Id; i++)
        {
            Clock.Advance(_options.StepPause ?? StepPause);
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
            var step = await LeaderNode.StepMoverAsync(Moving, Ct);
            seen.Add($"{step?.Kind}{step?.Ended}");
            if (step?.Kind == kind)
            {
                return;
            }
        }

        var at = await TryStateAsync();
        Assert.Fail($"No {kind} mover step in {steps} at {at?.State} {at?.Direction} durable={at?.Durable} move={at?.MoveId}: {string.Join(",", seen.TakeLast(5))} {Diagnostics()}");
    }

    /// <summary>One upkeep pass of the leader, which closes the claim of a swept move. The leader's own loop runs beside it.</summary>
    public Task StepUpkeepAsync() => LeaderNode.StepUpkeepAsync(Moving, Ct);

    /// <summary>Steps the leader's driver and mover until the sweep marker is stored. The mover's own loop runs beside them and can store it too.</summary>
    public async Task StepUntilSweptAsync(int steps = 60)
    {
        var state = await StateAsync();
        for (var i = 0; i < steps && state.Swept != state.Id; i++)
        {
            await StepUntilAsync(_ => true);
            while (InstanceGroupMover.GoesOnAtOnce(await LeaderNode.StepMoverAsync(Moving, Ct)))
            {
                // The next page of the pass.
            }

            state = await StateAsync();
        }

        state.Swept.Should().Be(state.Id, Diagnostics());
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
                var step = LeaderNode.StepMoverAsync(Moving, Ct);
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
            Clock.Advance(_options.StepPause ?? StepPause);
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
        var stamp = new DryRunStamp(Clock.GetUtcNow(), 1024, "ok", state.Id);
        await StoreStateFieldAsync(state.Id, StateFields.DryRun, stamp.Encode());
    }

    /// <summary>Writes keys of the fleet's own to the destination, so that a scan of it takes several pages, as on a server other tests have written to. They expire on their own.</summary>
    public async Task FillDestinationAsync(int count)
    {
        _filler = [.. Enumerable.Range(0, count).Select(i => (RedisKey)$"ime{_id}:filler:{i}")];
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var database = dst.GetDatabase();
        await Task.WhenAll(_filler.Select(key => database.StringSetAsync(key, "filler", TimeSpan.FromMinutes(5))));
    }

    /// <summary>Deletes the keys <see cref="FillDestinationAsync"/> wrote, and no other.</summary>
    public async Task DeleteFillerAsync()
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await dst.GetDatabase().KeyDeleteAsync(_filler);
    }

    /// <summary>Flips a done group to off as the cold start of an abandon does, which only an earlier build does for an instance move.</summary>
    public async Task FlipOffAsync(StateRecord done)
    {
        var prev = StateRecord.FormatPrev(done.State, done.Direction, done.NPop, done.Ep, done.Id);
        var at = Clock.GetUtcNow().ToUnixTimeMilliseconds();
        var target = new StateTarget(KeyMoveStates.Off, "none", 0, done.Ep + 1, MoveScripts.NewNonce(), prev, at, Clear: [StateFields.Fg, StateFields.Rg]);
        var flip = await LeaderNode.Sequence!.RunAsync(Moving, StateExpectation.Holding(done.Ep, done.Id, 1), target, new SequenceOptions(HoldsLease: () => true, Fence: LeaderNode.FenceOf(Moving)), Ct);
        flip.Outcome.Should().Be(TransitionOutcome.Completed, Diagnostics());
    }

    /// <summary>Finishes the connection recycle each node's acknowledgement of a cold start asked for: the reconnect runs in the background, and the node rebuilds its services on a check timed by the test clock, so a step taken in between runs over the closed connection.</summary>
    public async Task FinishRecycleAsync()
    {
        for (var node = 0; node < _nodes.Count; node++)
        {
            var reconnect = ((RedisConnector)_providers[node].GetRequiredService<IRedisConnector>()).ReconnectTask;
            reconnect.Should().NotBeSameAs(Task.CompletedTask, "the node's acknowledgement recycles its connection");
            await reconnect;
            await RewireAsync(_nodes[node].KeyMove!);
        }
    }

    /// <summary>The group's instance claim on the source and its mirror on the destination, as stored.</summary>
    public async Task<string[]> ClaimsAsync()
    {
        var (source, sourceKey) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        var (destination, destinationKey) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Dst);
        return [(await source.HashGetAsync(sourceKey, "im:" + Moving)).ToString(), (await destination.HashGetAsync(destinationKey, "imd:" + Moving)).ToString()];
    }

    /// <summary>Writes the group's instance claim on the source and its mirror on the destination, or deletes the one that is null.</summary>
    public async Task PutClaimsAsync(string? source, string? mirror)
    {
        var (src, sourceKey) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        var (dst, destinationKey) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Dst);
        await PutAsync(src, sourceKey, "im:" + Moving, source);
        await PutAsync(dst, destinationKey, "imd:" + Moving, mirror);

        static Task PutAsync(IDatabase database, RedisKey key, string field, string? value) =>
            value is null ? database.HashDeleteAsync(key, field) : database.HashSetAsync(key, field, value);
    }

    /// <summary>Opens the source claim of another group of the application, which keeps the replica modes stored until <see cref="CloseOtherClaimAsync"/>.</summary>
    public async Task OpenOtherClaimAsync()
    {
        var (source, key) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        (await source.HashSetAsync(key, OtherClaim, $"{ClaimGrammar.Open}|{Guid.NewGuid():N}|{InstanceMoveClaim.Descriptor}|")).Should().BeTrue();
    }

    public async Task CloseOtherClaimAsync()
    {
        var (source, key) = LeaderNode.InstanceParts!.Placement.Claim(RecordSide.Src);
        (await source.HashDeleteAsync(key, OtherClaim)).Should().BeTrue();
    }

    /// <summary>Writes one field on the state record of identity <paramref name="id"/>.</summary>
    public async Task StoreStateFieldAsync(string id, string field, string value)
    {
        await using var dst = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var scripts = new MoveScripts(_options.SharedPrefix ? dst.GetDatabase().WithKeyPrefix(SourcePrefix) : dst.GetDatabase(), true, RedisFixture.GetPrimaryVersion(dst));
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Moving);
        (await scripts.FieldsAsync(key, id, [(field, value)], [])).Should().Be(MoveScripts.Written);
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
    public Task<IReadOnlyList<string>> SourceDataKeysAsync() => DataKeysAsync(TwoServerFixture.Src!, SourcePrefix);

    /// <summary>The data keys of the moved cache on the destination server.</summary>
    public Task<IReadOnlyList<string>> DestinationDataKeysAsync() => DataKeysAsync(TwoServerFixture.Dst!, _options.SharedPrefix ? SourcePrefix : string.Empty);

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

    /// <summary>Stops a node as a killed process leaves it, with its consumer groups and no node entry as after a prune, and starts another one in its place.</summary>
    public async Task<string> ReplaceNodeAsync(int node)
    {
        var identity = $"ime{_id}n{node}";
        var left = await NodeGroupsAsync(identity);
        left.Should().NotBeEmpty("the node created its consumer groups");

        // A host that stops removes its groups; a killed one does not, so they are put back where they stood.
        await _providers[node].DisposeAsync();
        _providers.RemoveAt(node);
        _nodes.RemoveAt(node);
        foreach (var endpoint in new[] { TwoServerFixture.Src!, TwoServerFixture.Dst! })
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
            var database = mux.GetDatabase();
            var entries = (await database.HashKeysAsync(NodeList)).Where(field => field.ToString().Contains(identity, StringComparison.Ordinal)).ToArray();
            await database.HashDeleteAsync(NodeList, entries);
            foreach (var group in left.Where(group => group.Endpoint == endpoint))
            {
                if ((await database.StreamGroupInfoAsync(group.Stream)).All(found => found.Name != group.Name))
                {
                    await database.StreamCreateConsumerGroupAsync(group.Stream, group.Name, group.Delivered, createStream: false);
                }
            }
        }

        _nodes.Insert(node, await StartNodeAsync("r" + node));
        return left[0].Name;
    }

    public async Task<string> AddLeftNodeAsync()
    {
        var name = $"urn:left-{_id}";
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var database = mux.GetDatabase();
        var time = (RedisResult[])(await database.ExecuteAsync("TIME"))!;
        var advert = new NodeAdvertisement("test", name, [NodeAdvertisement.Json], new Dictionary<string, IReadOnlyList<string>>(), Left: true).Encode();
        await database.HashSetAsync(NodeList, name, $"{((long)time[0] * 1000) + ((long)time[1] / 1000)}|{advert}");
        return name;
    }

    /// <summary>The streams of <paramref name="group"/> on one of the two servers, each as its last entry, its entries and the names of its consumer groups; one that is absent is an empty text.</summary>
    public async Task<IReadOnlyDictionary<string, string>> StreamsAsync(RecordSide side, string group)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(EndpointOf(side));
        var database = mux.GetDatabase();
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var stream in Leader.InstanceStreams!.KeysOf(group))
        {
            RedisKey key = PrefixOf(side) + stream;
            if (!await database.KeyExistsAsync(key))
            {
                found[stream] = string.Empty;
                continue;
            }

            var entries = (await database.StreamRangeAsync(key)).Select(entry => entry.Id.ToString());
            var groups = (await database.StreamGroupInfoAsync(key)).OrderBy(info => info.Name, StringComparer.Ordinal).Select(info => info.Name);
            found[stream] = $"{(await database.StreamInfoAsync(key)).LastGeneratedId} [{string.Join(' ', entries)}] {string.Join(' ', groups)}";
        }

        return found;
    }

    /// <summary>Makes a consumer group of no node, with every entry still to read, on each stream of the group on one server.</summary>
    public async Task AddConsumerGroupAsync(RecordSide side, string group, string consumerGroup)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(EndpointOf(side));
        foreach (var stream in Leader.InstanceStreams!.KeysOf(group))
        {
            (await mux.GetDatabase().StreamCreateConsumerGroupAsync(PrefixOf(side) + stream, consumerGroup, "0-0", createStream: false)).Should().BeTrue();
        }
    }

    /// <summary>The values of a cache's keys on one of the two servers, as dumps.</summary>
    public async Task<IReadOnlyDictionary<string, string>> DataAsync(RecordSide side, string cache)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(EndpointOf(side));
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: $"{PrefixOf(side)}{LibraryPrefix}n:{cache}:*"))
        {
            found[key.ToString()] = Convert.ToHexString((await mux.GetDatabase().KeyDumpAsync(key))!);
        }

        return found;
    }

    /// <summary>Makes a consumer group of no node on a source stream of the group, and names the stream as the drain does and the leader's own group on it.</summary>
    public async Task<(string Stream, string Live)> AddUnreadGroupAsync(string consumerGroup)
    {
        var stream = Leader.InstanceStreams!.KeysOf(Moving)[0];
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var database = mux.GetDatabase();
        await database.StreamCreateConsumerGroupAsync(SourcePrefix + stream, consumerGroup, "0-0", createStream: false);
        var groups = await database.StreamGroupInfoAsync(SourcePrefix + stream);
        return (stream, groups.First(found => found.Name.Contains($"ime{_id}n0", StringComparison.Ordinal)).Name);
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

    private static string EndpointOf(RecordSide side) => side == RecordSide.Src ? TwoServerFixture.Src! : TwoServerFixture.Dst!;

    private static RouterBuilder WithModePick(RouterBuilder router, MoveModePick? pick) => pick is null ? router : router.UseMoveModePick(pick);

    private static KeyMoveCacheRegistration MoveCache(string name, string libraryPrefix, bool durable = false, bool noOrigin = false, string group = Group) => new()
    {
        Durable = durable,
        NoOrigin = noOrigin,
        AcceptRefill = noOrigin,
        Name = name,
        Group = group,
        InPlacePattern = name + ":*",
        ParseInPlaceKey = key => key,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, libraryPrefix + "n", name),
    };

    // A node tries a failed write of its entry again, as on a server that answers late or while the acknowledgement of a cold start replaces the node's connection.
    private static Task WriteEntryAsync(Router node) => UntilAsync(bound => node.Advertiser!.WriteAsync(bound), "the node writes its entry");

    // Every router writes the same node list, and the two-server tests run one at a time, so an entry left by an earlier test would hold the start's node list and flag checks.
    // A rewire starts a new driver loop, which StartNodeAsync had stopped, and the loop steps at once. The gate is held until the loop is stopped again, so only the fleet's own steps move the group.
    private static async Task RewireAsync(KeyMoveNode node)
    {
        node.Groups.TryEnter(Group).Should().BeTrue("no step runs while the fleet rewires");
        try
        {
            await node.RewireNowAsync();
            await node.Runtime!.Driver!.StopAsync();
        }
        finally
        {
            node.Groups.Exit(Group);
        }
    }

    private static bool At(StateRecord state, string target, string direction) =>
        state.Durable && state.State == target && (target == KeyMoveStates.Off || state.Direction == direction);

    private static async Task SendAsync(string endpoint, string command, params object[] arguments)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ExecuteAsync(command, arguments);
    }

    private static async Task<string?> InfoAsync(string endpoint, string section, string field)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        var info = await mux.GetServers()[0].InfoAsync(section);
        return info.SelectMany(group => group).FirstOrDefault(pair => pair.Key == field).Value;
    }

    private static Task<string?> RunIdAsync(string endpoint) => InfoAsync(endpoint, "server", "run_id");

    // A write may wait for the end of a pending state, and then it ends only after the next steps.
    private Task JumpAsync(StateRecord state, TimeSpan by)
    {
        if (state.Durable && Jumps is { } jumps)
        {
            return jumps(() => Clock.Advance(by));
        }

        Clock.Advance(by);
        return Task.CompletedTask;
    }

    private async Task<IReadOnlyList<string>> DataKeysAsync(string endpoint, string connectorPrefix)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
        var keys = new List<string>();
        await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: $"{connectorPrefix}{LibraryPrefix}n:{CacheName}:*"))
        {
            keys.Add(key.ToString());
        }

        return keys;
    }

    private async Task<List<(string Endpoint, string Stream, string Name, string Delivered)>> NodeGroupsAsync(string identity)
    {
        var found = new List<(string, string, string, string)>();
        foreach (var endpoint in new[] { TwoServerFixture.Src!, TwoServerFixture.Dst! })
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
            var database = mux.GetDatabase();
            foreach (var key in mux.GetServers()[0].Keys(pattern: $"*ime{_id}*router:*", pageSize: 100))
            {
                if (await database.KeyTypeAsync(key) != RedisType.Stream)
                {
                    continue;
                }

                foreach (var group in (await database.StreamGroupInfoAsync(key)).Where(group => group.Name.Contains(identity, StringComparison.Ordinal)))
                {
                    found.Add((endpoint, key.ToString(), group.Name, group.LastDeliveredId ?? "0-0"));
                }
            }
        }

        return found;
    }

    private string PrefixOf(RecordSide side) => side == RecordSide.Src || _options.SharedPrefix ? SourcePrefix : string.Empty;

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

    // A pass stands for the drain only once every node acknowledged the state, which the driver records.
    private Task DrainWhileCopyingAsync(StateRecord state) =>
        state is { Durable: true, State: KeyMoveStates.Copying, HoldAuto: "" } && state.AllAck == state.Id ? StepMoverAsync(InstanceMoverStepKind.Drained) : Task.CompletedTask;

    private async Task ReadFlagsAsync()
    {
        foreach (var (node, group) in _nodes.SelectMany(_ => Groups, (node, group) => (node, group)))
        {
            await node.KeyMove!.Stages.StepAsync(group, Ct);
        }
    }

    private async Task LeadAsync()
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            if (await LeaderNode.HoldLeaseAsync(Moving))
            {
                return;
            }

            foreach (var node in _nodes.Skip(1))
            {
                await node.KeyMove!.ReleaseLeaseAsync(Moving);
            }
        }

        Assert.Fail($"The leader could not hold the lease: {Diagnostics()}");
    }

    private async Task<Router> StartNodeAsync(string name)
    {
        var settings = Connection(_destinationEndpoint);
        settings[$"{Section}:KeyNamespace"] = "ime" + _id;
        settings[$"{Section}:SourceUri"] = $"urn:ime-{_id}-{name}";
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        if (_options.WithoutBroadcast)
        {
            settings[$"{Section}:BroadcastEnabled"] = "false";
            settings["Caching:BroadcastEnabled"] = "false";
        }

        if (!_options.UnsetReplicaCount)
        {
            settings[KeyMove + "ExpectedReplicasPerMaster"] = TwoServerFixture.Replicas;
        }

        EvidenceRun.AddTo(settings, Section + ":KeyMove");
        if (_marked)
        {
            settings[KeyMove + EvidenceRun.Setting] = nameof(FailoverEvidence.Simple);
        }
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
        foreach (var (setting, value) in _options.RouterSettings ?? new Dictionary<string, string>())
        {
            settings[$"{Section}:{setting}"] = value;
        }

        foreach (var (setting, value) in _options.NodeRouterSettings?.Invoke(name) ?? new Dictionary<string, string>())
        {
            settings[$"{Section}:{setting}"] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var move = MoveOptions(await SourceConnectorAsync());
        var pick = _options.PickMode ? await PickModeAsync(configuration, move.Source, new ManualTimeProvider(Clock.GetUtcNow())) : null;
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(Clock);
        services.AddCaching(
            configuration,
            builder => builder.AddRedisConnection().AddRedis(options =>
            {
                // The move reads the factory cache prefix through the app's own Redis key strategy, which a pass-through factory does not name.
                if (!_options.FactoryCache)
                {
                    options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
                }

                if (_options.SharedPrefix)
                {
                    options.KeyPrefix = SourcePrefix;
                }
            }).AddQueueRedis().AddBroadcast());
        if (_options.SharedPrefix)
        {
            var destination = await ConnectionMultiplexer.ConnectAsync(_destinationEndpoint);
            _sources.Add(destination);
            services.AddSingleton<IRedisConnector>(new PrefixingConnector(destination, SourcePrefix));
        }

        services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>().AddSingleton<ICacheEventFactory, CacheEventFactory>();
        services.AddCachingRouter(
            configuration,
            router => WithSetCaches(WithHashCache(WithStringCaches(WithModePick(WithScanPace(TwoServerFixture.WithReplicaProbeWait(router)), pick)
                .UseLibraryWhen(_ => true)
                .UseCutoverWhen(_ => true)
                .UseNodeIdentity($"ime{_id}{name}"))))
                .UseInstanceMove(move, moves => WithFactoryCache(WithSetMoves(WithHashMove(WithMoveCaches(WithGroups(moves.UseLibraryKeyPrefix(LibraryPrefix).OnAlert(_alerts.Enqueue))))))),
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

    private InstanceMoveOptions MoveOptions(IRedisConnector source) => new()
    {
        Groups = Groups,
        Source = source,
        StageSource = new IntFlagStageSource((group, _, _) => ValueTask.FromResult(_flags.GetValueOrDefault(group, Off))),
        ClockRegressionBound = _options.ClockRegressionBound ?? Bound,
        SlotIndependent = true,
    };

    private IConfiguration KeyMoveConfiguration(string name)
    {
        var settings = Connection(_sourceEndpoint);
        settings[$"{Section}:KeyNamespace"] = App;
        settings[$"{Section}:SourceUri"] = $"urn:ime-{_id}-{name}";
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        settings[KeyMove + "ExpectedReplicasPerMaster"] = TwoServerFixture.Replicas;
        settings[KeyMove + "ClockSkewBound"] = ClockSkewOff;
        return new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
    }

    private async Task<MoveModePick> PickModeAsync(IConfiguration configuration, IRedisConnector source, ManualTimeProvider clock)
    {
        var destination = await ConnectionMultiplexer.ConnectAsync(_destinationEndpoint);
        _sources.Add(destination);
        return await MoveModePickDriver.PickAsync(
            new MoveModePickOptions
            {
                Configuration = configuration,
                SectionName = Section,
                KeyNamespace = App,
                LibraryKeyPrefix = LibraryPrefix,
                Source = source,
                Groups = [Group],
                Destination = new PrefixingConnector(destination, _options.SharedPrefix ? SourcePrefix : string.Empty),
                TimeProvider = clock,
            },
            clock,
            Ct);
    }

    // Only the builder carries the scan pace; no configuration key sets it.
    private RouterBuilder WithScanPace(RouterBuilder router)
    {
        if (_options.UnpacedScans)
        {
            router.MoverOptions = new MoverOptions { MinScanInterval = TimeSpan.Zero };
        }

        return router;
    }

    private IEnumerable<FleetCache> StringCaches()
    {
        var caches = _options.Caches ?? [StringCache(CacheName)];
        caches = _options.TwoGroups ? [.. caches, StringCache(SecondCacheName, group: SecondGroup)] : caches;
        return _options.LocalCap > TimeSpan.Zero ? caches.Append(StringCache(LocalCacheName, localCap: _options.LocalCap)) : caches;
    }

    private RouterBuilder WithStringCaches(RouterBuilder router)
    {
        foreach (var cache in StringCaches())
        {
            router.Add(cache.Router);
        }

        return router;
    }

    private KeyMoveBuilder WithGroups(KeyMoveBuilder moves)
    {
        foreach (var group in Groups)
        {
            moves.AddGroup(group, listed: true);
        }

        return moves;
    }

    private KeyMoveBuilder WithMoveCaches(KeyMoveBuilder moves)
    {
        foreach (var cache in StringCaches())
        {
            moves.AddCache(cache.Move(LibraryPrefix));
        }

        return moves;
    }

    // The hash cache sets no MaxHashFields, so every part of the move reads the default cap.
    private RouterBuilder WithHashCache(RouterBuilder router) =>
        _options.HashCache ? router.AddHash(new RouterHashCacheRegistration<Item> { Name = HashCacheName, Group = Group, Source = _options.HashSource, WithoutSource = _options.HashSource is null, RedisKey = key => key }) : router;

    private RouterBuilder WithSetCaches(RouterBuilder router)
    {
        foreach (var (name, group) in _options.SetCaches)
        {
            router.AddSet(
                new RouterSetCacheRegistration { Name = name, Group = group, RedisKey = key => SetPrefix(name) + key },
                provider => provider.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis));
        }

        return router;
    }

    // A set has the same key on both servers.
    private string SetPrefix(string name) => $"{LibraryPrefix}s:{name}:";

    private KeyMoveBuilder WithSetMoves(KeyMoveBuilder moves)
    {
        foreach (var (name, group) in _options.SetCaches)
        {
            moves.AddCache(new KeyMoveCacheRegistration
            {
                Name = name,
                Group = group,
                InPlacePattern = SetPrefix(name) + "*",
                ParseInPlaceKey = key => key.StartsWith(SetPrefix(name), StringComparison.Ordinal) ? key[SetPrefix(name).Length..] : null,
                StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, LibraryPrefix + "s", name),
            });
        }

        return moves;
    }

    private KeyMoveBuilder WithHashMove(KeyMoveBuilder moves) => _options.HashCache ? moves.AddCache(MoveCache(HashCacheName, LibraryPrefix)) : moves;

    private void WithFactoryCache(KeyMoveBuilder moves)
    {
        if (_options.FactoryCache)
        {
            moves.AddFactoryCache(FactoryCacheDefinition);
        }
    }

    // The app's own source connection, under its hash-tagged key prefix.
    private async Task<IRedisConnector> SourceConnectorAsync()
    {
        var mux = await ConnectionMultiplexer.ConnectAsync(_sourceEndpoint);
        _sources.Add(mux);
        var connector = new PrefixingConnector(mux, SourcePrefix);
        return _options.OnSource is { } wrap
            ? InterceptingProxy.Wrap<IRedisConnector>(connector, (method, _) => method.Name == "get_" + nameof(IRedisConnector.Database) ? wrap(connector.Database) : InterceptingProxy.Proceed)
            : connector;
    }

    private Dictionary<string, string?> Connection(string endpoint) => new()
    {
        ["Caching:KeyNamespace"] = "ime" + _id,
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

    // A server with scripts whose replicas confirm nothing to this fleet: its user may not run WAIT.
    private async Task<string> WithoutWaitAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ExecuteAsync(Acl, "SETUSER", User, "on", ">" + UserPassword, "~*", "&*", "+@all", "-wait");
        return $"{endpoint},user={User},password={UserPassword}";
    }

    // A server that hides its replicas: this fleet's user on it may not run ROLE.
    private async Task<string> WithoutRoleAsync(string endpoint)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        await mux.GetServers()[0].ExecuteAsync(Acl, "SETUSER", User, "on", ">" + UserPassword, "~*", "&*", "+@all", "-role");
        return $"{endpoint},user={User},password={UserPassword}";
    }

    /// <summary>How the earlier format move is left on the source; by default as a finished one leaves it.</summary>
    internal sealed record FinishedFormatMove(string ClaimStatus = ClaimGrammar.Closed, string? StateId = null, bool Swept = true, string ControlState = KeyMoveStates.Done)
    {
        /// <summary>The state names the caches of the fleet as managed, as a router that serves the group at Done needs it.</summary>
        public bool Managed { get; init; }
    }

    /// <summary>A routed string cache and, given the fleet's library key prefix, its move registration.</summary>
    internal sealed record FleetCache(RouterCacheRegistration<Item> Router, Func<string, KeyMoveCacheRegistration> Move);

    /// <summary>A process whose router runs the key moves on the source.</summary>
    internal sealed record KeyMoveProcess(ServiceProvider Provider, MoveModePick Pick) : IAsyncDisposable
    {
        public Router Router { get; } = (Router)Provider.GetRequiredService<IRouter>();

        public ICache<Item> Cache => Router.Get<Item>(CacheName);

        /// <summary>The hash cache of <see cref="FleetOptions.HashCache"/>.</summary>
        public IHashCache<Item> HashCache => Router.GetHash<Item>(HashCacheName);

        /// <summary>The process reads the state and writes its entry.</summary>
        public async Task ApplyAsync()
        {
            await Router.KeyMove!.Monitor.StepAsync(Group, Ct);
            Router.KeyMove.StepAcknowledgement(Group);
            await WriteEntryAsync(Router);
        }

        public async ValueTask DisposeAsync()
        {
            // As a host does: the router says that it left while the container still gives it its connection.
            await Router.StopAsync(CancellationToken.None);
            await Provider.DisposeAsync();
            await Pick.DisposeAsync();
        }
    }

    /// <summary>What a cut throws to stop the leader inside its step.</summary>
    internal sealed class LeaderStoppedException : Exception;

    /// <summary>How the fleet is built.</summary>
    internal sealed record FleetOptions
    {
        public int Nodes { get; init; } = 2;

        /// <summary>Adds <see cref="SecondGroup"/> with the cache <see cref="SecondCacheName"/>.</summary>
        public bool TwoGroups { get; init; }

        /// <summary>The groups of the move, whose caches <see cref="Caches"/> then names; null for the usual ones.</summary>
        public IReadOnlyList<string>? Groups { get; init; }

        /// <summary>Turns the broadcast of both servers off, so no group has a stream.</summary>
        public bool WithoutBroadcast { get; init; }

        /// <summary>Each node picks its mode before it builds its container, as a process of the app does.</summary>
        public bool PickMode { get; init; }

        /// <summary>Whether the fleet sends the first-enable event of each group when it starts.</summary>
        public bool Enable { get; init; } = true;

        /// <summary>The source runs no scripts and no WAIT for this fleet's connections.</summary>
        public bool SourceWithoutScripts { get; init; }

        /// <summary>The destination runs no scripts and no WAIT for this fleet's connections.</summary>
        public bool DestinationWithoutScripts { get; init; }

        /// <summary>The source refuses ROLE for this fleet's connections.</summary>
        public bool SourceWithoutRole { get; init; }

        /// <summary>The destination refuses ROLE for this fleet's connections.</summary>
        public bool DestinationWithoutRole { get; init; }

        /// <summary>The source runs no WAIT for this fleet's connections.</summary>
        public bool SourceWithoutWait { get; init; }

        /// <summary>The destination runs no WAIT for this fleet's connections.</summary>
        public bool DestinationWithoutWait { get; init; }

        /// <summary>Adds the cache named <see cref="LocalCacheName"/> to the group, which keeps a local copy this long.</summary>
        public TimeSpan LocalCap { get; init; }

        /// <summary>How far a step of <see cref="AdvanceAsync"/> moves the clock while the state is pending; a shorter one leaves a waiting write its time.</summary>
        public TimeSpan? PendingPause { get; init; }

        /// <summary>No node sets how many replicas a primary has.</summary>
        public bool UnsetReplicaCount { get; init; }

        /// <summary>The source connector prefix carries no hash tag.</summary>
        public bool UntaggedSource { get; init; }

        /// <summary>Both connectors carry the app's own untagged prefix, as an app that keeps one key prefix on both servers has it.</summary>
        public bool SharedPrefix { get; init; }

        /// <summary>The routed string caches with their move registrations, in place of the default one; null keeps the default.</summary>
        public IReadOnlyList<FleetCache>? Caches { get; init; }

        /// <summary>The set caches of the fleet, each with the group it moves in.</summary>
        public IReadOnlyList<(string Name, string Group)> SetCaches { get; init; } = [];

        /// <summary>Also registers a hash cache with no field cap of its own.</summary>
        public bool HashCache { get; init; }

        /// <summary>The source of the hash cache; null registers it without one.</summary>
        public ISourceHashCache<Item>? HashSource { get; init; }

        /// <summary>The app's factory builds a factory cache, which the move registers with AddFactoryCache.</summary>
        public bool FactoryCache { get; init; }

        /// <summary>Settings of the router section, by name below it, such as <c>InstanceMove:Leftovers:MaxInPlaceKeys</c>.</summary>
        public IReadOnlyDictionary<string, string>? RouterSettings { get; init; }

        /// <summary>The node's scans wait nothing between pages. They wait on the test clock, so a driver step that scans several pages by itself, as a cold start's purge does, never ends otherwise.</summary>
        public bool UnpacedScans { get; init; }

        /// <summary>Settings of one node by its name (<c>n0</c>, <c>n1</c>, ...), applied after <see cref="RouterSettings"/>, for a fleet whose nodes are configured apart.</summary>
        public Func<string, IReadOnlyDictionary<string, string>?>? NodeRouterSettings { get; init; }

        /// <summary>The clock regression bound of the move; null for the usual three seconds.</summary>
        public TimeSpan? ClockRegressionBound { get; init; }

        /// <summary>Wraps each database the source connector of a node hands out.</summary>
        public Func<IDatabase, IDatabase>? OnSource { get; init; }

        /// <summary>How far the clock moves between two steps; null for the usual pause.</summary>
        public TimeSpan? StepPause { get; init; }

        /// <summary>The node cap of the mover rate in keys a second; null leaves it off.</summary>
        public double? GlobalKeysPerSecond { get; init; }
    }
}
