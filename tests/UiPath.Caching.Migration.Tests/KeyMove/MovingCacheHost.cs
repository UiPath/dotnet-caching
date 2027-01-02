using System.Collections.Concurrent;
using System.Net;
using System.Threading.Channels;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Runs a routed cache and its move controller on isolated Redis keys.</summary>
internal sealed class MovingCacheHost : IAsyncDisposable
{
    public const string Group = "group";

    /// <summary>The group of <see cref="TextsId"/> and <see cref="KeptRowsId"/> in a host with two groups.</summary>
    public const string SecondGroup = "second";
    public const string CacheId = "values";
    public const string TextsId = "texts";
    public const string RowsId = "rows";
    public const string KeptRowsId = "kept-rows";

    /// <summary>A key of the caches beside the string cache whose in-place key is the string cache's own for "kept".</summary>
    public const string StrayKey = "stray";

    /// <summary>A key of the caches beside the string cache whose in-place key reads back as no key.</summary>
    public const string OneWayKey = "one-way";

    // The server counts this pause in real time, but PassUntilCleanAsync advances only the fake clock: a long pause could outlast all its tries.
    private static readonly TimeSpan MoverPassPause = TimeSpan.FromMilliseconds(1);
    private static readonly TimeSpan Poll = TimeSpan.FromMilliseconds(50);

    // The fake clock runs ahead of the server's, as these tests advance it by minutes; a test of the skew check passes a real bound.
    private static readonly TimeSpan NoSkewCheck = Timeout.InfiniteTimeSpan;

    private readonly ConnectionMultiplexer _redis;
    private readonly string _name = $"move{Guid.NewGuid():N}";
    private readonly DateTimeOffset _dryRunAt;
    private readonly ConcurrentQueue<KeyMoveAlert> _alerts = new();
    private readonly Channel<Task> _versionPolls = Channel.CreateUnbounded<Task>();
    private readonly ConcurrentDictionary<string, DateTime> _expirations = new();
    private readonly Lock _utcSync = new();
    private readonly InPlaceSource _in_place;
    private readonly KeyMoveValueClasses _values = new();
    private readonly RegisteredGroupFacts _facts;
    private readonly StageDriverOptions _driverOptions = new()
    {
        AckInterval = Poll,
        AckStableWindow = Poll,
        FlagLowerHold = Poll,
        NodeListStableWindow = TimeSpan.Zero,
        CloseConfirm = TimeSpan.Zero,
        CopiedSoak = TimeSpan.Zero,
    };
    private readonly KeyMoveStateOptions _stateOptions;
    private readonly Func<EndPoint, CancellationToken, Task<ClockReading?>>? _clockRead;
    private readonly RegisteredKeySpace _space;
    private readonly RedisRouterMoveClaim _claim;
    private readonly SwitchableMoveRate _rate = new();
    private readonly SwitchableSchedulePoint _moverSchedule = new();
    private readonly ManualTimeProvider _inventoryRetryClock;
    private readonly bool _versioned;
    private readonly bool _mixed;
    private readonly bool _nodeClaim;
    private readonly bool _simple;
    private readonly SegmentVersionFormat _versionFormat;
    private readonly ConcurrentDictionary<string, int> _stages = new(StringComparer.Ordinal);
    private readonly bool _twoGroups;
    private readonly Dictionary<string, string> _observedPasses = [];
    private ServiceProvider? _services;
    private string _connection = string.Empty;
    private bool _withoutSource;
    private bool _cutOver = true;
    private int _sourceCalls;
    private Router _router = null!;

    private MovingCacheHost(ConnectionMultiplexer redis, ObservedClock clock, bool cluster, bool acceptRefill, TimeSpan clockSkewBound, TimeSpan? clockSkewInterval, Func<EndPoint, CancellationToken, Task<ClockReading?>>? clockRead, bool versioned, KeyMoveLeftoverSettings? leftovers, bool mixed, bool nodeClaim, int replicas, FailoverEvidence evidence, bool twoGroups)
    {
        _twoGroups = twoGroups;
        _versioned = versioned;
        _mixed = mixed;
        _nodeClaim = nodeClaim;
        _driverOptions = _driverOptions with { Leftovers = leftovers ?? _driverOptions.Leftovers };
        _redis = redis;
        Clock = clock;
        MoverClock = new ObservedClock(clock.GetUtcNow());
        RateClock = new ObservedClock(MoverClock.Manual);
        _inventoryRetryClock = new ManualTimeProvider(clock.GetUtcNow());
        _dryRunAt = clock.GetUtcNow();
        _versionFormat = new SegmentVersionFormat($"n:{_name}~", ",c:");
        _simple = evidence == FailoverEvidence.Simple;
        _in_place = new InPlaceSource(redis, versioned ? _name + "~v2" : _name, CountSourceCall);
        _clockRead = clockRead;
        _stateOptions = new KeyMoveStateOptions
        {
            ExpectedReplicasPerMaster = cluster ? null : replicas,
            LeaseRenewInterval = Poll * 4,
            PollInterval = Poll,
            SlowPollInterval = Poll,
            ReplicaLagMax = Poll * 2,
            UpkeepInterval = Timeout.InfiniteTimeSpan,
            ClockSkewBound = clockSkewBound,
            ClockSkewCheckInterval = clockSkewInterval,
            FailoverEvidence = evidence,
        };
        Names = new MoveKeyNames(string.Empty, Prefix, cluster);
        var version = RedisFixture.GetPrimaryVersion(redis);
        Scripts = new MoveScripts(Db, true, version);
        Topology = new MultiplexerTopology(redis, string.Empty, true, version, _stateOptions.ExpectedReplicasPerMaster, barrierWait: _stateOptions.BarrierWait);
        var cache = new KeyMoveCache(
            CacheId,
            Group,
            true,
            false,

            // A simple move takes a cache without an origin only when its lost entries may be filled again.
            acceptRefill || _simple,
            null,
            InPlace("*"),
            InPlace,
            key => Parse(key, InPlace(string.Empty)),
            Standard("*"),
            Standard,
            key => key.EndsWith('}') ? Parse(key[..^1], Prefix + "standard:{") : null);

        // A versioned cache writes v2, follows v1, and keeps a version in its set for an hour after it was last seen.
        // Its standard keys carry no version, so every version maps to the one standard key; the router refuses a versioned cache with no such map.
        Registration = versioned ? cache with { Version = "v2", PreviousVersion = "v1", MaxSourceTtl = TimeSpan.FromHours(1), FormatStandardOf = (key, _) => Standard(key) } : cache;
        Registrations = mixed ? [Registration, Beside(TextsId, false, KeyMoveKind.String), Beside(RowsId, false, KeyMoveKind.Hash), Beside(KeptRowsId, true, KeyMoveKind.Hash)] : [Registration];
        _space = new RegisteredKeySpace(Registrations, Prefix);
        _facts = new RegisteredGroupFacts(Registrations, claimWired: true);
        _claim = new RedisRouterMoveClaim(new ClaimStore(Db, Names.Claim(_name), true, version), _facts);
    }

    public ObservedClock Clock { get; }

    /// <summary>The group the calls of the host move and read; the other one keeps its stage.</summary>
    public string Moving { get; set; } = Group;

    public IReadOnlyCollection<KeyMoveAlert> Alerts => _alerts;

    public ObservedClock MoverClock { get; }

    public ObservedClock RateClock { get; }

    public IDatabase Db => _redis.GetDatabase();

    public MoveKeyNames Names { get; }

    public MultiplexerTopology Topology { get; }

    public ICache<List<long>> Cache => _router.Get<List<long>>(CacheId);

    /// <summary>The string cache with an origin of a mixed group.</summary>
    public ICache<List<long>> Texts => _router.Get<List<long>>(TextsId);

    /// <summary>The Redis key no script of the router reaches in a mixed group: each one is lost before it runs.</summary>
    public string? LostKey { get; set => Volatile.Write(ref field, value); }

    /// <summary>How many reads, writes and deletes of the router reached the older client.</summary>
    public int SourceCalls => Volatile.Read(ref _sourceCalls);

    public CutoverCoordinator Cutovers => _router.Core.Cutovers!;

    /// <summary>The operator commands an application resolves.</summary>
    public IKeyMoveOperations Operations => _services!.GetRequiredService<IKeyMoveOperations>();

    public IReadOnlyList<string>? VersionsAtStart { get; private set; }

    public IReadOnlyList<string>? DurableVersions => Node.Versions.Of(CacheId);

    public IReadOnlyList<string> UnionOthers => ((RoutedCache<List<long>>)Cache).Versions!.Others;

    public KeyMoveNode Node => _router.KeyMove!;

    public KeyMoveRuntime Runtime => Node.Runtime!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Prefix => _name + ":";

    // What a state of a running move holds besides its stage: the failover evidence it was started with.
    private HashEntry[] Mode => _simple ? [new(StateFields.FailoverEvidence, StateFields.SimpleEvidence)] : [];

    private KeyMoveCache Registration { get; }

    private KeyMoveCache[] Registrations { get; }

    private string[] Groups => _twoGroups ? [Group, SecondGroup] : [Group];

    private string[] CacheIds => [.. Registrations.Select(cache => cache.Name)];

    private MoveScripts Scripts { get; }

    private RedisKey Record => Names.ControlFor(Group, InPlace(string.Empty));

    private KeyMoveClient<List<long>> MoveClient => (KeyMoveClient<List<long>>)((RoutedCache<List<long>>)Cache).Library;

    private ICache Library => _services!.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);

    private StageDriver Driver => Runtime.Driver!;

    private MoverHostedService Mover => _router.Library!.Started.OfType<MoverHostedService>().Single();

    public static async Task<MovingCacheHost> CreateAsync(RedisFixture fixture, bool cluster = false, bool acceptRefill = false, Func<IStateTopology, IStateTopology>? wrapInventoryTopology = null, TimeSpan? clockSkewBound = null, TimeSpan? clockSkewInterval = null, Func<EndPoint, CancellationToken, Task<ClockReading?>>? clockRead = null, bool versioned = false, bool failInitialVersionStamp = false, bool applicationAdmin = true, Action<ConfigurationOptions>? configureApplication = null, KeyMoveLeftoverSettings? leftovers = null, bool mixed = false, bool nodeClaim = false, FailoverEvidence? evidence = null, bool twoGroups = false)
    {
        var connection = cluster ? Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING") : fixture.ConnectionString;
        var requireCluster = Environment.GetEnvironmentVariable("KEYMOVE_E2E_REQUIRE_CLUSTER") == "1";
        if (cluster)
        {
            const string missing = "Redis Cluster endpoint is unavailable. Set REDIS_CLUSTER_CONNECTION_STRING.";
            if (requireCluster)
            {
                Assert.False(string.IsNullOrWhiteSpace(connection), missing);
            }

            Assert.SkipWhen(string.IsNullOrWhiteSpace(connection), missing);
        }
        else
        {
            Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        }

        var redisOptions = ConfigurationOptions.Parse(connection!);
        redisOptions.AllowAdmin = true;
        redisOptions.AbortOnConnectFail = true;
        ConnectionMultiplexer redis;
        try
        {
            redis = await ConnectionMultiplexer.ConnectAsync(redisOptions);
        }
        catch (RedisConnectionException ex) when (cluster && !requireCluster)
        {
            Assert.Skip($"Redis Cluster is unreachable: {ex.Message}");
            throw;
        }

        var host = new MovingCacheHost(redis, new ObservedClock(await KeyMoveKit.ServerTimeAsync(redis.GetDatabase())), cluster, acceptRefill, clockSkewBound ?? NoSkewCheck, clockSkewInterval, clockRead, versioned, leftovers, mixed, nodeClaim, cluster ? 0 : await ReplicasAsync(redis), evidence ?? EvidenceRun.Mode, twoGroups);
        try
        {
            // The application connection of the router keeps admin mode off when asked; the test's own connection above is the one that reads the server.
            var application = ConfigurationOptions.Parse(redisOptions.ToString());
            application.AllowAdmin = applicationAdmin;
            configureApplication?.Invoke(application);
            await host.StartRouterAsync(application.ToString(includePassword: true), wrapInventoryTopology, failInitialVersionStamp);
            return host;
        }
        catch
        {
            await host.DisposeAsync().AsTask().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
    }

    public static async Task AdvanceMoverPollAsync(ObservedClock clock)
    {
        var poll = MoverKit.Quick.MoverPollInterval;
        while (true)
        {
            var (delay, due) = await clock.NextAlarmAsync(Ct);
            if (delay == poll && due > clock.GetTimestamp())
            {
                clock.Advance(poll);
                return;
            }
        }
    }

    public string InPlace(string key) => _in_place.RedisKey(key);

    public string Standard(string key) => Prefix + "standard:{" + key + "}";

    /// <summary>The hash caches of a mixed group: <see cref="RowsId"/> has an origin and <see cref="KeptRowsId"/> has none.</summary>
    public IHashCache<List<long>> Rows(string cacheId) => _router.GetHash<List<long>>(cacheId);

    /// <summary>What the superseded marker of an in-place key holds, or null when there is none.</summary>
    public async Task<string?> MarkerOfAsync(string inPlaceKey) =>
        await Db.HashGetAsync(Names.ControlFor(Group, inPlaceKey), Names.MarkerField(inPlaceKey), CommandFlags.DemandMaster).WaitAsync(Ct);

    /// <summary>Ends the retries of a cache, as the end of its node does.</summary>
    public Task EndRetriesAsync(string cacheId) =>
        _router.Find<List<long>>(cacheId)?.StopRetriesAsync() ?? _router.FindHash<List<long>>(cacheId)!.StopRetriesAsync();

    /// <summary>The keys Redis holds for one cache of the group on one side.</summary>
    public async Task<string[]> KeysOfAsync(string cacheId, MoveSide side)
    {
        var cache = Registrations.Single(c => c.Name == cacheId);
        return await KeysAsync(side == MoveSide.InPlace ? cache.InPlacePattern : cache.StandardPattern);
    }

    /// <summary>The Redis key of a cache's key on one side.</summary>
    public string KeyOf(string cacheId, MoveSide side, string key)
    {
        var cache = Registrations.Single(c => c.Name == cacheId);
        return side == MoveSide.InPlace ? cache.FormatInPlace(key) : cache.FormatStandard(key);
    }

    public async Task SeedAsync(string key, List<long> value, DateTimeOffset? deadline = null)
    {
        var expiry = deadline is { } at ? new Expiration(at.UtcDateTime) : Expiration.Default;
        Assert.True(await Db.StringSetAsync(InPlace(key), InPlaceEnvelope.Write(value), expiry).WaitAsync(Ct));
        if (deadline is not null)
        {
            _expirations[key] = (await RedisFixture.ReadExpiryAsync(Db, InPlace(key), Ct))!.Value.Latest;
        }
        else
        {
            _expirations.TryRemove(key, out _);
        }
    }

    /// <summary>Writes the standard key of <paramref name="key"/> as the library does when no move runs, as a deploy that ran in the library path left it.</summary>
    public async Task SeedStandardAsync(string key, List<long> value, DateTimeOffset deadline) =>
        Assert.True(await Library.SetAsync(CacheKey.Verbatim(Standard(key)), value, await ClientDeadlineAsync(deadline), policy: null, token: Ct));

    public async Task<DateTimeOffset> ClientDeadlineAsync(DateTimeOffset deadline) =>
        Clock.ToDateTimeOffset(deadline - await KeyMoveKit.ServerTimeAsync(Db));

    public async Task PrepareMoveAsync(IStateTopology? inventoryTopology = null)
    {
        var state = await StateAsync();
        var retryClock = new ManualTimeProvider(Clock.GetUtcNow());
        var inventory = await CompleteInventoryAsync(Inventory(retryClock, inventoryTopology).RunAsync(Moving, Ct), retryClock);
        var estimate = 1024L * inventory!.Movable;
        var dryRun = new DryRunStamp(_dryRunAt, estimate, $"{DryRunClasses.Movable}={inventory.Movable}", state.Id);
        await Scripts.FieldsAsync(Names.State(Moving), state.Id, [(StateFields.DryRun, dryRun.Encode())], []).WaitAsync(Ct);
    }

    public async Task SetStageAsync(int stage)
    {
        _stages[Moving] = stage;
        (await Node.Stages.StepAsync(Moving, Ct)).Should().BeTrue();
        await AdvertiseAsync();
    }

    public async Task<StateRecord> AdvanceAsync(string target, string direction = "fwd", int steps = 5)
    {
        await ApplyStateAsync();
        var state = await StateAsync();
        StepOutcome? step = null;
        // A transition whose proof was missed on a busy machine is written and not durable yet: a later step of the leader finishes it.
        for (var i = 0; !HasArrived(state) && i < (state.State == target && !state.Durable ? steps + 5 : steps); i++)
        {
            if (state is { State: "S3" } && target == "S4")
            {
                await WaitForMoverPassAsync(state.Direction);
            }

            step = await StepAsync(HasArrived);
            state = await StateAsync();
        }

        bool HasArrived(StateRecord at) => at.State == target && at.Direction == direction && at.Durable && (target != "S3" || at.AllAck == at.Id);

        state.State.Should().Be(target, $"{step?.Plan} {step?.Result} {Diagnostics()}");
        state.Direction.Should().Be(direction);
        state.Durable.Should().BeTrue($"{step?.Plan} {step?.Result} {Diagnostics()}");
        if (target == "S3")
        {
            state.AllAck.Should().Be(state.Id);
        }

        if (Moving == Group)
        {
            MoveClient.PlanFor(write: false).Act?.Id.Should().Be(state.Id);
        }

        Node.Monitor.AckedFor(Moving)?.Id.Should().Be(state.Id);
        return state;
    }

    /// <summary>One step of the leader, which ends as soon as the group <paramref name="hasArrived"/>: with a fast mover the passes after that would take it past the stage.</summary>
    public async Task<StepOutcome?> StepAsync(Func<StateRecord, bool>? hasArrived = null)
    {
        Clock.Advance(_stateOptions.ReplicaLagMax);
        var step = await StepOnceAsync();

        // The leader reads an inventory that ran off its step on the next pass.
        for (var pass = 0; pass < 3 && step?.Result is null && !await IsThereAsync() && Driver.InventoryFlights(Moving) is var flights && (!flights.IsCompleted || Driver.InventoryUnread(Moving)); pass++)
        {
            await CompleteInventoryAsync(Task.WhenAny(flights), _inventoryRetryClock);
            step = await StepOnceAsync();
        }

        return step;

        async Task<bool> IsThereAsync() => hasArrived is not null && hasArrived(await StateAsync());
    }

    public async Task WaitForPendingRulesAsync(string id)
    {
        await ApplyStateAsync();
        Node.Monitor.CurrentState(Moving).Should().Match<StateRecord>(state => !state.Durable && state.Id == id);
        MoveClient.PlanFor(write: false).Rules.Reads.Should().Be(ReadRule.UnionStandardFirst);
    }

    public async Task WaitForMoverPassAsync(string direction = "fwd")
    {
        var state = await StateAsync();
        if (_observedPasses.GetValueOrDefault(Moving) != state.Id)
        {
            await AdvanceMoverPollAsync(Clock);
            _observedPasses[Moving] = state.Id;
        }

        await PassUntilCleanAsync(direction);
    }

    /// <summary>Lets the movers of a host with two groups pass until <paramref name="group"/> had a pass with nothing to retry. Each group has its own mover, and one step of the clock wakes them all.</summary>
    public async Task WaitForGroupMoverPassAsync(string group, string direction = "fwd")
    {
        _observedPasses[group] = (await Runtime.Store.ReadAsync(group, Ct))!.Id;
        var passes = new MoverPasses(Node.ScanUnits!, Db, Names, _space, Runtime.Store.ReadAsync);
        for (var waits = 0; !await passes.FinishedAfterAckAsync(group, direction, Ct); waits++)
        {
            waits.Should().BeLessThan(200, $"a mover pass of {group} must finish with nothing to retry, {Diagnostics()}");
            Clock.Advance(MoverKit.Quick.MoverPollInterval);
            MoverClock.Advance(await MoverClock.NextTimerAsync(Ct));
        }
    }

    /// <summary>Lets the mover pass until one pass had nothing to retry. Under traffic a pass can lose a key to a writer.</summary>
    public async Task WaitForCleanMoverPassAsync(string direction = "fwd")
    {
        _observedPasses[Moving] = (await StateAsync()).Id;
        await AdvanceMoverPollAsync(Clock);
        await PassUntilCleanAsync(direction);
    }

    public async Task ExpectAlertAsync(string code, string? gate = null, string? detail = null)
    {
        if (code == "flag_below_closed")
        {
            (await StepAsync())?.Plan.Kind.Should().Be(StepKind.None);
        }

        var step = await StepAsync() ?? throw new InvalidOperationException(Diagnostics());
        Assert.False(step.Plan.Kind is StepKind.Transit or StepKind.ColdStart, $"The driver advanced instead of reporting {code}.");
        step.Plan.AlertList.Should().Contain(alert => alert.Code == code
            && (detail == null || alert.Detail == detail)
            && (gate == null || alert.Detail.Split(',', StringSplitOptions.None).Any(entry => entry.StartsWith(gate + ":", StringComparison.Ordinal))),
            Diagnostics());
    }

    public async Task ExpectDrainBlockedAsync()
    {
        await ExpectAlertAsync("stage_pending");
        Clock.Advance(_stateOptions.ReplicaLagMax);
        await ExpectAlertAsync("stage_pending");
    }

    public Task UpkeepAsync() => Node.StepUpkeepAsync(Moving, Ct);

    /// <summary>The in-place key of a version of the versioned cache: the version stands in the cache name, <c>n:{name}~{version},c:{key}</c>.</summary>
    public string InPlaceOf(string key, string version) => _versionFormat.Format(key, SegmentVersionFormat.Of(version));

    /// <summary>The router's Clear of the cache.</summary>
    public Task ClearAsync() => _router.ClearAsync(CacheId, Ct);

    /// <summary>Returns once the node's version loop waits for a poll the clock has not reached, so no step of it runs beside the test's own; each scheduled poll is a signal, read in order.</summary>
    public async Task VersionLoopIdleAsync()
    {
        while (true)
        {
            var poll = await _versionPolls.Reader.ReadAsync(Ct);
            if (!poll.IsCompleted)
            {
                return;
            }
        }
    }

    /// <summary>The leader's step of the version sets and the node's read of them.</summary>
    public async Task StepVersionsAsync()
    {
        (await Node.HoldLeaseAsync(Moving)).Should().BeTrue();
        await Node.StepVersionsAsync(Moving, Ct);
    }

    /// <summary>Expires the rules the data path keeps, so its next call takes them from the snapshot the node holds.</summary>
    public void ExpireCachedRules() => Clock.Advance(TimeSpan.FromMilliseconds(100));

    public void ExpireDrainInventory() => Clock.Advance(InventoryMoverStatus.ReuseFor);

    public async Task<StateRecord> StateAsync() =>
        await Runtime.Store.ReadAsync(Moving, Ct) ?? throw new InvalidOperationException("The Redis state is absent.");

    /// <summary>Writes a durable state straight into Redis, as a restore to another copy does.</summary>
    public Task PutStateAsync(string state, string direction, long ep) =>
        Db.HashSetAsync(Names.State(Moving), [new("st", state), new("dir", direction), new("ep", ep), new("id", "restored-" + state), new("dur", "1"), .. Mode]).WaitAsync(Ct);

    public Task LoseStateAsync() => Db.KeyDeleteAsync(Names.State(Moving)).WaitAsync(Ct);

    /// <summary>The state hash as it stands, for <see cref="RollStateBackAsync"/>.</summary>
    public Task<HashEntry[]> CopyStateAsync() => Db.HashGetAllAsync(Names.State(Moving), CommandFlags.DemandMaster).WaitAsync(Ct);

    /// <summary>Puts an earlier state hash in the place of the stored one, as a failover to a replica that lagged does.</summary>
    public async Task RollStateBackAsync(params HashEntry[] earlier)
    {
        await LoseStateAsync();
        await Db.HashSetAsync(Names.State(Moving), earlier).WaitAsync(Ct);
    }

    /// <summary>Deletes the group's control record, the only one on a server that is no cluster.</summary>
    public async Task LoseRecordsAsync() => (await Db.KeyDeleteAsync(Record).WaitAsync(Ct)).Should().BeTrue();

    public Task<HashEntry[]> CopyRecordAsync() => Db.HashGetAllAsync(Record, CommandFlags.DemandMaster).WaitAsync(Ct);

    public async Task PutRecordAsync(params HashEntry[] record)
    {
        await LoseRecordsAsync();
        await Db.HashSetAsync(Record, record).WaitAsync(Ct);
    }

    /// <summary>The look at the failover evidence, which builds the services of the node again when the mode has to change. Their leader steps only when the test says so.</summary>
    public async Task FollowEvidenceAsync()
    {
        // The clock stands, so this waits for an upkeep that has the group and never gives up.
        (await Node.Groups.TryEnterAsync(Moving, TimeSpan.FromMinutes(1), Clock, Ct)).Should().BeTrue();
        try
        {
            await Node.FollowEvidenceNowAsync();
            await Driver.StopAsync();
        }
        finally
        {
            Node.Groups.Exit(Moving);
        }
    }

    /// <summary>Marks the stored transition uncommitted, as a leader that stopped before the commit leaves it.</summary>
    public async Task UncommitAsync()
    {
        await Db.HashSetAsync(Names.State(Moving), [new(StateFields.Durable, "0")]).WaitAsync(Ct);
        await Db.HashDeleteAsync(Names.State(Moving), StateFields.CommitBegun).WaitAsync(Ct);
        await Db.HashSetAsync(Record, [new(StateFields.Durable, "0")]).WaitAsync(Ct);
    }

    /// <summary>Writes the group's claim field, or deletes it for null.</summary>
    public Task PutClaimAsync(string? value) => value is null
        ? Db.HashDeleteAsync(Names.Claim(_name), RouterMoveClaim.Field(Moving)).WaitAsync(Ct)
        : Db.HashSetAsync(Names.Claim(_name), RouterMoveClaim.Field(Moving), value).WaitAsync(Ct);

    /// <summary>Takes the leader lease for another node, as a leader elsewhere holds it.</summary>
    public async Task LeadElsewhereAsync()
    {
        await Node.ReleaseLeaseAsync(Moving);
        (await new LeaderLease(Scripts, Names.Lead(Moving), _stateOptions, Clock).TryHoldAsync()).Should().BeTrue();
    }

    /// <summary>Runs <paramref name="command"/> while a step of the group runs on the node, until the command stops waiting for its turn.</summary>
    public async Task<T> RunBesideStepAsync<T>(Func<Task<T>> command)
    {
        Node.Groups.TryEnter(Moving).Should().BeTrue();
        try
        {
            var running = command();
            Clock.Advance(_stateOptions.LeaseRenewInterval);
            return await running;
        }
        finally
        {
            Node.Groups.Exit(Moving);
        }
    }

    /// <summary>The key move reads the state, and the router does not.</summary>
    public Task ReadStateAsync() => Node.Monitor.StepAsync(Moving, Ct);

    public async Task ApproveAsync(string kind)
    {
        var confirmation = ApprovalKinds.ConfirmTexts.GetValueOrDefault(kind, "verified by the operator");
        (await Runtime.Commands.ApproveAsync(Moving, kind, confirmation, "operator", Ct)).Should().Be(ApproveResult.Stored);
    }

    public Task<InitResult> TakeCachesAsync(params string[] caches) => Runtime.Store.InitAsync(Moving, caches, Ct);

    public async Task<TransitionOutcome> InterruptTransitionAsync(string next, int requestedStage)
    {
        await SetStageAsync(requestedStage);
        var state = await StateAsync();
        if (state.State == "S0")
        {
            _claim.InterruptOpen = true;
            try
            {
                return (await StepAsync())?.Result?.Outcome ?? throw new InvalidOperationException(Diagnostics());
            }
            finally
            {
                _claim.InterruptOpen = false;
            }
        }

        var advertiser = _router.Advertiser!;
        await ApplyStateAsync();
        var advert = new NodeAdvert(advertiser.Field, TimeSpan.Zero, advertiser.Current().Tokens);
        advert.Acknowledges(Moving, state).Should().BeTrue();
        var passes = new MoverPasses(Node.ScanUnits!, Db, Names, _space, Runtime.Store.ReadAsync);
        var retryClock = new ManualTimeProvider(Clock.GetUtcNow());
        var mover = new InventoryMoverStatus(Inventory(retryClock), Clock, passes.FinishedAfterAckAsync);
        var flags = new FlagViews(_driverOptions, Clock);
        if (requestedStage < StepPlanner.StageFlagOf(state))
        {
            // The leader turns back only for a flag that stayed low.
            flags.Sample(Moving, [advert], StepPlanner.StageFlagOf(state));
            Clock.Advance(_driverOptions.FlagLowerHold);
        }

        var input = new StepInput(
            Moving,
            state,
            [advert],
            [advert],
            flags.Sample(Moving, [advert], StepPlanner.StageFlagOf(state)),
            _driverOptions.AckStableWindow,
            Clock.GetUtcNow(),
            null,
            null,
            null,
            _stateOptions.StaleAfter(Poll),
            _facts,
            approved => new PreflightChecker(Topology, _stateOptions).CheckAsync(approved, Ct),
            async () =>
            {
                var found = await Runtime.Data.InspectStandardAsync(Moving, Ct);
                return (StandardCount?)new StandardCount(found.Owned, found.Blocked, found.Stopped, false, found.NoTtl, found.Names, found.TrackingExceeded);
            },
            () => mover.DrainSettledAsync(Moving, state, Ct),
            () => mover.ResidueSettledAsync(Moving, state, Ct),
            () => throw new InvalidOperationException("No interrupted transition asks whether the sweep of the way back is done."));
        var plan = await CompleteInventoryAsync(StepPlanner.DecideAsync(input, _driverOptions), retryClock);
        Assert.Equal(StepKind.Transit, plan.Kind);
        var spec = Assert.IsType<TransitionSpec>(plan.Spec);
        Assert.Equal(next, spec.State);

        var ep = state.Ep + 1;
        var id = MoveScripts.NewNonce();
        var (set, clear) = Generations.Of(spec.Binding, state, id);
        var target = new StateTarget(
            spec.State,
            spec.Direction,
            spec.NPop,
            ep,
            id,
            StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, state.Id),
            Clock.GetUtcNow().ToUnixTimeMilliseconds(),
            MoveId: spec.NewMoveId ? ep : null,
            Clear: clear,
            Set: set);
        var sequence = new TransitionSequence(Topology, Names, _stateOptions, time: Clock);
        var options = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        return (await sequence.RunAsync(Moving, StateExpectation.Holding(state.Ep, state.Id, 1), target, options, Ct)).Outcome;
    }

    // The router runs the mover; the host stops it once the router is up, and a test starts it with the rate and schedule it wants.
    public async Task StartMoverAsync(IKeyMoveHealthSource? health = null, ISchedulePoint? schedule = null)
    {
        var units = _services!.GetRequiredService<IScanUnits>();
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions
        {
            HealthTimeout = TimeSpan.FromSeconds(1),
            EvaluationInterval = TimeSpan.FromSeconds(1),
            StartKeysPerSecond = 1e12,
            MaxKeysPerSecond = 1e12,
            StartBytesPerSecond = 1e15,
            MaxBytesPerSecond = 1e15,
        });
        _rate.Inner = health is null
            ? AimdMoveRate.CreateDefault(units, options, RateClock)
            : new AimdMoveRate(health, options, RateClock);
        _moverSchedule.Inner = schedule ?? NoSchedulePoint.Instance;
        await Mover.StartAsync(Ct);
    }

    public Task StopMoverAsync() =>
        _router?.Library?.Started.OfType<MoverHostedService>().SingleOrDefault()?.StopAsync(CancellationToken.None) ?? Task.CompletedTask;

    public Task WaitForHealthCompletionAsync()
    {
        var rate = Assert.IsType<AimdMoveRate>(_rate.Inner);
        return Task.WhenAll(rate.HealthObservation, rate.HealthCancellation).WaitAsync(Ct);
    }

    public async Task<string[]> InPlaceKeysAsync() => await KeysAsync(InPlace("*"));

    public async Task<string[]> StandardKeysAsync() => await KeysAsync(Prefix + "standard:*");

    public Task AssertValueAsync(string key, List<long>? expected) => AssertValueCoreAsync(key, expected, Ct);

    public async Task AssertValueCoreAsync(string key, List<long>? expected, CancellationToken token)
    {
        var actual = await Cache.GetAsync(CacheKey.Verbatim(key), token);
        if (expected is null)
        {
            actual.Should().BeNull($"the acknowledged delete for {key} must be visible");
        }
        else
        {
            actual.Should().Equal(expected, $"the latest acknowledged value for {key} must be visible");
        }
    }

    public async Task<bool> SetAsync(string key, List<long> value, DateTimeOffset? deadline, CancellationToken token)
    {
        var serverNow = await FollowServerTimeAsync();
        var expires = deadline is { } at ? Clock.ToDateTimeOffset(at - serverNow) : (DateTimeOffset?)null;

        var acknowledged = expires is { } until
            ? await Cache.SetAsync(CacheKey.Verbatim(key), value, until, token)
            : await Cache.SetAsync(CacheKey.Verbatim(key), value, token);
        if (acknowledged && deadline is not null)
        {
            _expirations[key] = (await RedisFixture.ReadExpiryAsync(Db, Standard(key), token)
                ?? await RedisFixture.ReadExpiryAsync(Db, InPlace(key), token))!.Value.Latest;
        }
        else if (acknowledged)
        {
            _expirations.TryRemove(key, out _);
        }

        return acknowledged;
    }

    /// <summary>The server checks marked-write deadlines against UTC; keep fake timers independent of that clock.</summary>
    public async Task<DateTimeOffset> FollowServerTimeAsync()
    {
        var serverNow = await KeyMoveKit.ServerTimeAsync(Db);
        lock (_utcSync)
        {
            var offset = serverNow - Clock.Manual.GetUtcNow();
            if (offset > Clock.UtcOffset)
            {
                Clock.UtcOffset = offset;
            }
        }

        return serverNow;
    }

    public async Task WriteAsync(string key, List<long> value) =>
        Assert.True(await SetAsync(key, value, null, Ct), $"The write for {key} was refused.");

    public async Task AssertStandardBytesMatchLibraryWriteAsync(string key, List<long> value, DateTimeOffset deadline)
    {
        var reference = Prefix + "reference:" + key;
        var expires = await ClientDeadlineAsync(deadline);
        Assert.True(await Library.SetAsync(CacheKey.Verbatim(reference), value, expires, policy: null, token: Ct));
        var bytesWrittenByLibrary = (byte[]?)(await Db.StringGetAsync(reference, CommandFlags.DemandMaster).WaitAsync(Ct));
        var bytesAfterMove = (byte[]?)(await Db.StringGetAsync(Standard(key), CommandFlags.DemandMaster).WaitAsync(Ct));
        Assert.NotNull(bytesWrittenByLibrary);
        Assert.Equal(bytesWrittenByLibrary, bytesAfterMove);
        var movedExpiry = await RedisFixture.ReadExpiryAsync(Db, Standard(key), Ct);
        // Promotion subtracts the capture-to-snapshot time from the lifetime, so it may expire earlier but never later.
        (movedExpiry?.Earliest).Should().NotBeNull().And.BeOnOrBefore(_expirations[key], $"moving {key} must not extend its lifetime");
    }

    public async Task AssertStandardLedgerAsync(IReadOnlyDictionary<string, List<long>?> ledger)
    {
        foreach (var (key, value) in ledger)
        {
            var bytes = (byte[]?)(await Db.StringGetAsync(Standard(key), CommandFlags.DemandMaster).WaitAsync(Ct));
            if (value is null)
            {
                Assert.Null(bytes);
            }
            else
            {
                Assert.NotNull(bytes);
                var (_, standardValue) = ((IByteCodecCache)Library).Decode<List<long>>(bytes, null);
                standardValue.Should().Equal(value, $"Redis N must contain the last acknowledged value for {key}");
            }
        }

        (await StandardKeysAsync()).Should().BeEquivalentTo(ledger.Where(entry => entry.Value is not null).Select(entry => Standard(entry.Key)));
    }

    public Task StopNodeAsync() => Node.StopAsync();

    /// <summary>Stops the router and starts another over what Redis holds, and lets it act on the stage it finds.</summary>
    public async Task RestartAsync()
    {
        await StopMoverAsync();
        await DisposeServicesAsync();
        await StartRouterAsync(_connection, null, false, resume: true);
        await ApplyStateAsync();
    }

    /// <summary>Stops the router and starts another over the state and the keys that are there, with the cache registered with no source.</summary>
    public async Task RestartWithoutSourceAsync()
    {
        await StopMoverAsync();
        await DisposeServicesAsync();
        _withoutSource = true;
        await StartRouterAsync(_connection, null, false, resume: true);
    }

    /// <summary>Stops the router and starts another over the state and the keys that are there, with every setting of the group off, and lets it act on the stage it finds.</summary>
    public async Task RestartWithCutoverOffAsync()
    {
        await StopMoverAsync();
        await DisposeServicesAsync();
        _cutOver = false;
        await StartRouterAsync(_connection, null, false, resume: true);
        await ApplyStateAsync();
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopMoverAsync();
        }
        finally
        {
            try
            {
                if (_services is not null)
                {
                    await DisposeServicesAsync();
                }
            }
            finally
            {
                try
                {
                    foreach (var batch in (await KeysAsync($"*{_name}*")).Chunk(256))
                    {
                        await Task.WhenAll(batch.Select(key => Db.KeyDeleteAsync(key)));
                    }
                }
                finally
                {
                    await _redis.DisposeAsync();
                }
            }
        }
    }

    // A start needs the replicas it expects, so a server without one expects none.
    private static async Task<int> ReplicasAsync(ConnectionMultiplexer redis)
    {
        var primary = redis.GetServers().First(server => !server.IsReplica);
        return await primary.RoleAsync() is Role.Master master ? master.Replicas.Count : 0;
    }

    private static string? Parse(string key, string prefix) =>
        key.StartsWith(prefix, StringComparison.Ordinal) ? key[prefix.Length..] : null;

    private static async Task<T> CompleteInventoryAsync<T>(Task<T> operation, ManualTimeProvider retryClock)
    {
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        while (!operation.IsCompleted)
        {
            var timer = retryClock.NextTimerAsync(waiting.Token).AsTask();
            if (await Task.WhenAny(operation, timer) == operation)
            {
                await waiting.CancelAsync();
                try
                {
                    // A timer read in the same moment is applied, so a background scan waiting on it is not stranded.
                    retryClock.Advance(await timer);
                }
                catch (OperationCanceledException)
                {
                    // No timer was read.
                }

                break;
            }

            retryClock.Advance(await timer);
        }

        return await operation;
    }

    private void CountSourceCall() => Interlocked.Increment(ref _sourceCalls);

    private string GroupOf(string id) => _twoGroups && id is TextsId or KeptRowsId ? SecondGroup : Group;

    private string[] CachesOf(string group) => [.. CacheIds.Where(id => GroupOf(id) == group)];

    private string BesideName(string id) => $"{_name}-{id}";

    private KeyMoveCache Beside(string id, bool noOrigin, KeyMoveKind kind)
    {
        var (inPlace, standard) = ($"{(kind == KeyMoveKind.Hash ? "h" : "n")}:{BesideName(id)},c:", $"{Prefix}{id}:{{");
        return new KeyMoveCache(
            id,
            GroupOf(id),
            noOrigin,
            false,
            noOrigin && _simple,
            null,
            inPlace + "*",
            key => key switch { StrayKey => InPlace("kept"), OneWayKey => $"{inPlace}{OneWayKey}#", _ => inPlace + key },
            key => key.EndsWith('#') ? null : Parse(key, inPlace),
            standard + "*",
            key => standard + key + "}",
            key => key.EndsWith('}') ? Parse(key[..^1], standard) : null,
            Kind: kind);
    }

    // The timer of a pass says nothing about its move: one of the pass before a new state id can still be unread. Only the record of the pass does.
    private async Task PassUntilCleanAsync(string direction)
    {
        var passes = new MoverPasses(Node.ScanUnits!, Db, Names, _space, Runtime.Store.ReadAsync);
        var waits = 0;
        while (!await passes.FinishedAfterAckAsync(Moving, direction, Ct))
        {
            (waits++).Should().BeLessThan(200, $"a mover pass must finish with nothing to retry, {Diagnostics()}");

            // A pass that comes too early waits for what is left of its pace, which is no whole pause.
            MoverClock.Advance(await MoverClock.NextTimerAsync(Ct));
        }
    }

    private async Task<StepOutcome?> StepOnceAsync()
    {
        (await Node.HoldLeaseAsync(Moving)).Should().BeTrue();
        await ApplyStateAsync();
        var step = await CompleteInventoryAsync(Driver.StepAsync(Moving, Ct), _inventoryRetryClock);
        await ApplyStateAsync();
        return step;
    }

    private async Task ApplyStateAsync()
    {
        foreach (var group in Groups)
        {
            await Node.Monitor.StepAsync(group, Ct);
            new AckCoordinator(Node.Monitor, Node.Gate, _driverOptions, Clock).Tick(group);
        }

        ExpireCachedRules();
        await AdvertiseAsync();
    }

    private async Task AdvertiseAsync() => (await _router.Advertiser!.WriteAsync(Ct)).Should().BeTrue();

    private async Task DisposeServicesAsync()
    {
        // A write of unknown outcome settles on the fake clock, which no longer moves.
        foreach (var id in CacheIds)
        {
            if (_router?.Find<List<long>>(id) is { } cache)
            {
                await cache.StopRetriesAsync();
                await cache.Pending.FlushAsync();
            }

            if (_router?.FindHash<List<long>>(id) is { } rows)
            {
                await rows.StopRetriesAsync();
                await rows.Pending.FlushAsync();
            }
        }

        await _services!.DisposeAsync();
    }

    private async Task StartRouterAsync(string connection, Func<IStateTopology, IStateTopology>? wrapInventoryTopology, bool failInitialVersionStamp, bool resume = false)
    {
        _connection = connection;
        var state = new KeyMoveSetup(
            [.. Groups.Select(group => new GroupRegistration(group, true, true, CachesOf(group)))],
            new IntFlagStageSource((group, _, _) => ValueTask.FromResult(_stages.GetValueOrDefault(group))),
            _facts,
            _space,
            _nodeClaim ? null : _claim,
            Prefix)
        {
            RouterClaimKey = _nodeClaim ? Names.Claim(_name) : null,
            Caches = Registrations,
            Values = _values,
            State = _stateOptions,
            Driver = _driverOptions,
            Alert = _alerts.Enqueue,
            VersionPollScheduled = poll => _versionPolls.Writer.TryWrite(poll),
            InventoryScanOverride = (_inventoryRetryClock, wrapInventoryTopology),
            ClockRead = _clockRead,

            // The node of a test keeps its connection through an abandon, since nothing rewires it between two steps.
            RecycleConnections = static () => { },
        };
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = _name,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = connection,
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["RouterCaching:KeyNamespace"] = _name,
            ["RouterCaching:SourceUri"] = "urn:" + _name,
            ["RouterCaching:Redis:FormatNegotiation:AdvertiseInterval"] = "00:00:00.100",
            ["RouterCaching:Redis:FormatNegotiation:LivenessWindow"] = "00:00:02",
            ["RouterCaching:Redis:FormatNegotiation:UpgradeHold"] = "00:00:03",
        }).Build();
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(Clock).AddSingleton<IMoveRate>(_rate);
        var adverts = Db.WithKeyPrefix(Prefix);
        Task<RedisKey>? heldAdvert = null;
        if (failInitialVersionStamp)
        {
            await Db.StringSetAsync(Names.VersionAnchors(Group, CacheId), "wrong type");
            // Hold the first router advert off Redis while the test exercises the startup window.
            var attempted = new TaskCompletionSource<RedisKey>(TaskCreationOptions.RunContinuationsAsynchronously);
            heldAdvert = attempted.Task;
            adverts = InterceptingProxy.Wrap(adverts, (method, args) =>
            {
                if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || !Equals(args[0], NodeListStore.WriteScript))
                {
                    return InterceptingProxy.Proceed;
                }

                attempted.TrySetResult(((RedisKey[])args[1]!)[0]);
                return Task.FromResult(RedisResult.Create(RedisValue.EmptyString));
            });
        }
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis(options =>
            options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance));
        SendReplicaReadsToThePrimary(services);
        services.AddCachingRouter(
            configuration,
            builder =>
            {
                builder.MoverOptions = MoverKit.Quick with { MoverPassInterval = MoverPassPause };
                builder.MoverSchedule = _moverSchedule;
                builder.MoverClock = MoverClock;
                if (!failInitialVersionStamp)
                {
                    builder.UseCutoverWhen(_ => _cutOver);
                }

                builder
                .UseLibraryWhen(_ => _cutOver && !failInitialVersionStamp)
                .UseEnvelope(new InPlaceEnvelopeProxy())
                .UseSourceConnection(() => adverts)
                .UseKeyMoveSetup(state)
                .Add(new RouterCacheRegistration<List<long>>
                {
                    Name = CacheId,
                    Group = Group,
                    Source = _withoutSource ? null : _in_place,
                    WithoutSource = _withoutSource,
                    RedisKey = InPlace,
                    Version = _versioned ? () => "v2" : null,
                    PreviousVersion = _versioned ? "v1" : null,
                    StandardKeyFormat = _versioned ? _versionFormat : null,
                });
                AddMixedCaches(builder);
            },
            "RouterCaching");
        _services = services.BuildServiceProvider();
        _router = (Router)_services.GetRequiredService<IRouter>();

        await RouterTestBase.WaitForLibraryAsync(_router, Ct);

        // No fake time has passed since the node started, so no version loop step has run yet.
        VersionsAtStart = Node.Versions.Of(CacheId);
        await Driver.StopAsync();
        await Node.Monitor.StopAsync();
        await Node.Stages.StopAsync();
        await StopMoverAsync();
        foreach (var group in Groups)
        {
            await Node.Monitor.StepAsync(group, Ct);
        }

        if (resume)
        {
            return;
        }

        foreach (var group in Groups)
        {
            (await Runtime.Commands.InitAsync(group, CachesOf(group), Ct)).Code.Should().Be(MoveScripts.StateCreated);
        }

        if (heldAdvert is not null)
        {
            var key = await heldAdvert.WaitAsync(Ct);
            (await adverts.HashExistsAsync(key, _router.Advertiser!.Field)).Should().BeFalse();
            await Node.Monitor.StepAsync(Group, Ct);
        }
        else
        {
            foreach (var group in Groups)
            {
                Moving = group;
                await AdvanceAsync("S0", "none");
            }

            Moving = Group;
        }
    }

    private void SendReplicaReadsToThePrimary(IServiceCollection services)
    {
        if (!_mixed)
        {
            return;
        }

        var connector = services.Last(service => service.ServiceType == typeof(IRedisConnector)).ImplementationFactory!;
        services.AddSingleton<IRedisConnector>(provider => new DecoratingConnector((IRedisConnector)connector(provider), database => DatabaseHooks.OnPrimary(database, () => LostKey)));
    }

    private void AddMixedCaches(RouterBuilder builder)
    {
        if (!_mixed)
        {
            return;
        }

        builder.Add(new RouterCacheRegistration<List<long>> { Name = TextsId, Group = GroupOf(TextsId), Source = new InPlaceSource(_redis, BesideName(TextsId), CountSourceCall), RedisKey = key => KeyOf(TextsId, MoveSide.InPlace, key) });
        foreach (var id in new[] { RowsId, KeptRowsId })
        {
            builder.AddHash(new RouterHashCacheRegistration<List<long>> { Name = id, Group = GroupOf(id), Source = new InPlaceHashSource(_redis, BesideName(id), CountSourceCall), RedisKey = key => KeyOf(id, MoveSide.InPlace, key) });
        }
    }

    private async Task<string[]> KeysAsync(string pattern)
    {
        var results = new List<string>();
        foreach (var server in _redis.GetServers().Where(server => !server.IsReplica))
        {
            await foreach (var key in server.KeysAsync(Db.Database, pattern))
            {
                results.Add(key.ToString());
            }
        }

        return [.. results.Order(StringComparer.Ordinal)];
    }

    private KeyInventory Inventory(ManualTimeProvider retryClock, IStateTopology? topology = null)
    {
        var scanner = new MasterScanner(() => [.. _redis.GetServers().Where(server => !server.IsReplica)], topology ?? Topology, Db.Database, string.Empty, retryClock, Poll);
        return new KeyInventory(scanner, _space, Runtime.Store, Db, string.Empty, Clock, values: _values);
    }

    private string Diagnostics() => string.Join(" ", _alerts.TakeLast(8).Select(alert => $"{alert.Code}({alert.Detail})"));
}
