using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The client under test over the two-server kit: reads on a connection of their own per side, and the writer's effects on the kit's connections.
internal sealed class InstanceMoveRig : IAsyncDisposable
{
    public const string Name = "items";
    public const string DoneSwept = "swept";

    private const string OldFence = "f0";

    private readonly ConnectionMultiplexer _readSrc;
    private readonly ConnectionMultiplexer _readDst;

    private InstanceMoveRig(TwoServerKit kit, ConnectionMultiplexer readSrc, ConnectionMultiplexer readDst, RigOptions options)
    {
        Kit = kit;
        _readSrc = readSrc;
        _readDst = readDst;
        Breaker = options.Breaker ?? new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 20 }, kit.Time, _ => Task.CompletedTask);
        Cache = new InstanceMoveCacheRequirements(Name, options.Durable, options.NoOrigin, options.AtMostOnce, options.HardExpiry);
        var reads = new InstanceWitness(kit.Placement, side => ScriptsOn(side, side == RecordSide.Src ? options.ReadsOnSrc(readSrc.GetDatabase().WithKeyPrefix(kit.SrcPrefix)) : options.ReadsOnDst(readDst.GetDatabase())), kit.Generations, kit.Time);
        var effects = new InstanceWitness(kit.Placement, side => ScriptsOn(side, side == RecordSide.Src ? options.EffectsOnSrc(kit.RawSrc) : options.EffectsOnDst(kit.RawDst)), kit.Generations, kit.Time);
        Runtime = new InstanceMoveRuntimeStub
        {
            Witness = reads,
            Breaker = Breaker,
            Time = kit.Time,
            Writer = new InstanceWriter(effects, Breaker, TimeSpan.FromHours(1), new ReplicaWaitHook(options.ReplicaWait ?? ((_, _, _) => Task.FromResult(true)), options.ReplicaWaitFails)),
        };
        Client = new InstanceMoveClient<Item>(kit.Group, Cache, key => kit.LibraryPrefix + key, ItemCodec.Instance, Runtime, kit.Time, () => Settle);
        HashClient = new InstanceMoveHashClient<Item>(
            kit.Group, Cache with { MaxHashFields = InstancePromotionOptions.DefaultMaxHashFields }, key => kit.LibraryPrefix + key, options.HashCodec ?? new ItemHashCodec(systemFields: true), Runtime, kit.Time, () => Settle);
    }

    public static TimeSpan Settle { get; } = TimeSpan.FromSeconds(30);

    public TwoServerKit Kit { get; }

    public InstanceMoveRuntimeStub Runtime { get; }

    public InstanceMoveClient<Item> Client { get; }

    public InstanceMoveHashClient<Item> HashClient { get; }

    public InstanceSourceBreaker Breaker { get; }

    public InstanceMoveCacheRequirements Cache { get; }

    public static async Task<InstanceMoveRig> OpenAsync(TwoServerFixture fixture, bool reverse = false, RigOptions? options = null)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: options?.Scripts ?? true, DstScripts: options?.Scripts ?? true));
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            if (reverse)
            {
                var copying = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Preparing, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
                var preparing = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            }

            var readSrc = await ConnectAsync(TwoServerFixture.Src!);
            var readDst = await ConnectAsync(TwoServerFixture.Dst!);
            return new InstanceMoveRig(kit, readSrc, readDst, options ?? new RigOptions());
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }

    public static StateRecord At(StateRecord copying, string stage) => stage == DoneSwept
        ? copying with { State = KeyMoveStates.Done, Swept = copying.Id }
        : copying with { State = stage };

    public InstanceKeyRecords Records(RecordSide side, string key) =>
        Kit.Placement.Names(side).WitnessRecords(side, Kit.Group, Kit.LibraryPrefix + key);

    public RedisKey Data(RecordSide side, string key) => Records(side, key).Effect.Data;

    public IDatabase Raw(RecordSide side) => side == RecordSide.Src ? Kit.RawSrc : Kit.RawDst;

    // A database on the connection the client reads through, which no effect of the writer uses.
    public IDatabase ReadsOn(RecordSide side) => side == RecordSide.Src ? _readSrc.GetDatabase().WithKeyPrefix(Kit.SrcPrefix) : _readDst.GetDatabase();

    // The state the client runs under, and the old fence the writer's second step replaces.
    public async Task<StateRecord> UseAsync(string stage, bool reverse = false)
    {
        var state = (await Kit.ReadStateAsync())!;
        state = reverse ? state with { State = stage } : At(state, stage);
        Runtime.Current = state;
        await Raw(reverse ? RecordSide.Src : RecordSide.Dst).StringSetAsync(Records(reverse ? RecordSide.Src : RecordSide.Dst, "k").Effect.Fence, OldFence);
        return state;
    }

    // Moves the clock for a write that waits for a state, until the write ends.
    public async Task<WriteResult> EndsAsync(ValueTask<WriteResult> write)
    {
        var poll = InstanceMoveHost.ReadCatchUpReuse;
        var running = write.AsTask();
        while (await Task.WhenAny(running, Kit.Time.WhenTimerAsync(() => Kit.Time.HasTimerDueIn(poll))) != running)
        {
            Kit.Time.Advance(poll);
        }

        return await running;
    }

    public async ValueTask DisposeAsync()
    {
        await _readSrc.DisposeAsync();
        await _readDst.DisposeAsync();
        await Kit.DisposeAsync();
    }

    private static Task<ConnectionMultiplexer> ConnectAsync(string endpoint) =>
        ConnectionMultiplexer.ConnectAsync($"{endpoint},syncTimeout=10000,asyncTimeout=10000");

    private MoveScripts ScriptsOn(RecordSide side, IDatabase database) => side == RecordSide.Src
        ? Kit.SrcCapabilities.MoveScriptsOn(database, "src")
        : Kit.DstCapabilities.MoveScriptsOn(database, "dst");

    internal sealed record RigOptions
    {
        public bool Scripts { get; init; } = true;

        public bool NoOrigin { get; init; }

        public bool Durable { get; init; }

        public bool AtMostOnce { get; init; }

        public bool HardExpiry { get; init; }

        public InstanceSourceBreaker? Breaker { get; init; }

        public IKeyMoveHashCodec<Item>? HashCodec { get; init; }

        public Func<RecordSide, RedisKey, CancellationToken, Task<bool>>? ReplicaWait { get; init; }

        public Func<RecordSide, bool>? ReplicaWaitFails { get; init; }

        public Func<IDatabase, IDatabase> ReadsOnSrc { get; init; } = database => database;

        public Func<IDatabase, IDatabase> ReadsOnDst { get; init; } = database => database;

        public Func<IDatabase, IDatabase> EffectsOnSrc { get; init; } = database => database;

        public Func<IDatabase, IDatabase> EffectsOnDst { get; init; } = database => database;
    }
}
