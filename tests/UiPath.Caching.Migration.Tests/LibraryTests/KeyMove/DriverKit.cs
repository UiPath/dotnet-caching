using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader's loop over a real state store with a simulated fleet and the seams faked; time is the kit's manual clock.
internal sealed class DriverKit : IAsyncDisposable
{
    private readonly StageDriverServices _services;

    private DriverKit(StateKit kit, StageDriverOptions options, bool withMonitor, Func<ITransitionSequence, ITransitionSequence>? wrapSequence, bool sweeper, Func<StateKit, MarkerSweeper>? sweeperFactory, Func<StateKit, SetDrainGate>? sets)
    {
        var drain = sets?.Invoke(kit);
        if (withMonitor)
        {
            Monitor = new GroupStateMonitor(kit.Store, kit.Options, kit.Time);
            Monitor.Register([new GroupRegistration(kit.Group, false, true)]);
        }

        Kit = kit;
        Options = options;
        Fleet = new SimulatedFleet(kit.Store, kit.Group);
        Facts = new FakeGroupFacts();
        _services = new StageDriverServices(kit.Store, kit.Scripts, kit.Names, wrapSequence is null ? kit.Sequence : wrapSequence(kit.Sequence), kit.Preflight, kit.Ledger, Fleet, Facts, Claim, Data, Mover, _ => LeaseCheck?.Invoke() ?? HoldsLease, Monitor, null, a => Alerts.Add((a.Code, a.Detail)), _ => Fence, kit.Upkeep, new RetireGate(kit.ControlDb, kit.Names, kit.Options, kit.Time), sweeperFactory?.Invoke(kit) ?? (sweeper ? new MarkerSweeper(kit.ControlDb, kit.Scripts, kit.Names, kit.Options, kit.Time) : null), RunDryRunAsync, Sets: drain, LeaseTerm: _ => LeaseTerm);
        Driver = CreateDriver();
        Commands = new StageCommands(kit.Store, kit.Scripts, kit.Names, drain);
    }

    public StateKit Kit { get; }

    public StageDriverOptions Options { get; }

    public SimulatedFleet Fleet { get; }

    public FakeGroupFacts Facts { get; }

    public FakeMoveClaim Claim { get; } = new();

    public FakeGroupData Data { get; } = new();

    public FakeMoverStatus Mover { get; } = new();

    public GroupStateMonitor? Monitor { get; }

    public StageDriver Driver { get; }

    /// <summary>Lets the inventories a step started finish before the clock moves on, as a step interval would.</summary>
    public bool SettleInventories { get; set; }

    // Runs before and after each clock advance, so a row with counts on the test clock moves it only while they are parked.
    public Func<Task>? Settle { get; set; }

    public StageCommands Commands { get; }

    public bool HoldsLease { get; set; } = true;

    /// <summary>How many times the lease was taken, as the lease itself counts it.</summary>
    public long LeaseTerm { get; set; } = 1;

    /// <summary>Runs in place of the lease answer at the start of every step, for a test that needs to act inside a step.</summary>
    public Func<bool>? LeaseCheck { get; set; }

    public LeaseFence? Fence { get; set; }

    public List<(string Code, string Detail)> Alerts { get; } = [];

    public string Group => Kit.Group;

    public Func<string> DryRunSummary { get; set; } = () => "none";

    public int DryRuns { get; private set; }

    /// <summary>Non-null makes the dry run stop at a pause of the move rate with this detail.</summary>
    public Func<string?> DryRunPause { get; set; } = () => null;

    public static async Task<DriverKit> CreateAsync(RedisContainerFixture fixture, bool useScripts = true, StageDriverOptions? options = null, KeyMoveStateOptions? state = null, bool withMonitor = false, Func<ITransitionSequence, ITransitionSequence>? wrapSequence = null, bool retireSweeper = true, Func<StateKit, MarkerSweeper>? sweeperFactory = null, Func<StateKit, SetDrainGate>? sets = null)
    {
        var kit = await StateKit.StandaloneAsync(fixture, useScripts, state ?? new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" });
        return new DriverKit(kit, options ?? new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero }, withMonitor, wrapSequence, retireSweeper, sweeperFactory, sets);
    }

    public static DriverKit Over(StateKit kit, StageDriverOptions? options = null) =>
        new(kit, options ?? new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero }, false, null, true, null, null);

    public StageDriver CreateDriver(IMoveClaim? claim = null, Func<string, StateRecord, LeaseFence, CancellationToken, Task<bool>>? completeSweep = null, ITransitionSequence? sequence = null, StateStore? store = null, StageDriverOptions? options = null, WiredEvidence? evidence = null, InstanceGateInputs? gates = null) =>
        new(_services with { Gates = gates, Evidence = evidence, Claim = claim ?? Claim, CompleteSweep = completeSweep, Sequence = sequence ?? _services.Sequence, Store = store ?? _services.Store }, options ?? Options, Kit.Options, new FlagViews(options ?? Options, Kit.Time), new ViewStability(Kit.Time), Kit.Time);

    public async Task SetLeaseFenceAsync()
    {
        var fence = new LeaseFence(Kit.Names.Lead(Group), MoveScripts.NewNonce());
        await Kit.ControlDb.StringSetAsync(fence.Key, fence.Token);
        Fence = fence;
    }

    public async Task<StateRecord> StateAsync() => (await Kit.Store.ReadAsync(Group, CancellationToken.None))!;

    // Init with a current dry run, so callers can exercise the later steps.
    public async Task<StateRecord> PrepareAsync()
    {
        await Kit.InitAsync("a");
        var state = await StateAsync();
        var dry = new DryRunStamp(Kit.Time.GetUtcNow(), 1_000, "ok", state.Id).Encode();
        await Kit.Scripts.FieldsAsync(Kit.StateKey, state.Id, [(StateFields.DryRun, dry)], []);
        return await StateAsync();
    }

    public async Task<StepOutcome?> StepAsync(TimeSpan? advance = null)
    {
        var outcome = await Driver.StepAsync(Group, CancellationToken.None);
        if (SettleInventories)
        {
            await Task.WhenAny(Driver.InventoryFlights(Group));
        }

        if (Settle is { } before)
        {
            await before();
        }

        Kit.Time.Advance(advance ?? TimeSpan.FromSeconds(1));
        if (Settle is { } after)
        {
            await after();
        }

        return outcome;
    }

    // Steps until the stored state is the one asked for and durable.
    public async Task<StateRecord> StepUntilAsync(string state, string direction = "fwd", int max = 60, TimeSpan? advance = null)
    {
        for (var step = 0; step < max; step++)
        {
            var current = await StateAsync();
            if (current.State == state && current.Direction == direction && current.Durable)
            {
                return current;
            }

            await StepAsync(advance);
        }

        throw new Xunit.Sdk.XunitException($"The group never reached {state} {direction}; it is at {(await StateAsync()).State}. Alerts: {string.Join(" ", Alerts.TakeLast(6).Select(a => $"{a.Code}{{{a.Detail}}}"))}");
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await Kit.Db.KeyDeleteAsync([Kit.Names.DryRun(Group), Kit.Names.DryRun(Group, MoverPasses.Reverse), Kit.Names.Lead(Group)]);
        }
        finally
        {
            await Kit.DisposeAsync();
        }
    }

    private Task<bool> RunDryRunAsync(StateStore store, string group, string id, LeaseFence fence, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        DryRuns++;
        if (DryRunPause() is { } paused)
        {
            throw new DryRunPausedException(paused);
        }

        var stamp = new DryRunStamp(Kit.Time.GetUtcNow(), 1_000, DryRunSummary(), id);
        return store.StoreDryRunAsync(group, "fwd", id, stamp, [new("scanned", "0")], Options.DryRunMaxAge, fence);
    }
}
