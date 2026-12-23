using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The group's in-place format move, driven by the real leader loop over the source of a two-server kit, with the router claim and the done sweep as the application runs them.</summary>
internal sealed class FormatMoveRun : IAsyncDisposable
{
    private const string Cache = "a";
    private const string ScanSource = "test-unit";

    private readonly ConnectionMultiplexer _claimConnection;
    private readonly IScanUnits _units;
    private readonly IDatabase _control;
    private readonly DoneSweep _sweep;
    private readonly StageDriver _driver;
    private long? _doneAt;

    private FormatMoveRun(TwoServerKit two, ConnectionMultiplexer claimConnection, bool sweeps)
    {
        Two = two;
        _claimConnection = claimConnection;
        State = StateKit.OverSource(two);
        Kit = DriverKit.Over(State);
        Kit.Facts.Claims = true;
        Kit.Facts.AcceptRefill = true;
        var claimDb = claimConnection.GetDatabase().WithKeyPrefix(two.SrcPrefix);
        Claims = new ClaimStore(claimDb, two.Placement.Claim(RecordSide.Src).Key, true, two.SrcCapabilities.Version);
        var tokens = new StateAcquisitionTokens(State.Scripts, State.ControlDb, State.Names.State);
        Claim = new RouterMoveClaim(Claims, State.ControlDb, tokens, State.Options, State.Time);
        _units = new MultiplexerScanUnits(() => claimConnection);
        _control = State.ControlDb;
        _sweep = new DoneSweep(_units, State.Topology, _control, State.Names, new FakeKeySpace("std", two.Group + ":residue:"), State.Options, State.Time);
        _driver = Kit.CreateDriver(Claim, sweeps ? SweepAsync : null);
        Removal = new GroupRemoval(State.Store, State.Scripts, State.Scripts, State.Names, Claim.DropAsync);
    }

    public TwoServerKit Two { get; }

    public StateKit State { get; }

    public DriverKit Kit { get; }

    public ClaimStore Claims { get; }

    public RouterMoveClaim Claim { get; }

    public GroupRemoval Removal { get; }

    public string ClaimField => "rt:" + Two.Group;

    /// <summary>Starts the move; with <paramref name="leaderDryRun"/> no dry run is stamped, so the leader runs its own before the start.</summary>
    public static async Task<FormatMoveRun> StartAsync(TwoServerKit two, bool sweeps, bool leaderDryRun = false)
    {
        var connection = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},allowAdmin=true,syncTimeout=10000,asyncTimeout=10000");
        var run = new FormatMoveRun(two, connection, sweeps);
        await run.Kit.SetLeaseFenceAsync();
        if (leaderDryRun)
        {
            await run.State.InitAsync(Cache);
        }
        else
        {
            await run.Kit.PrepareAsync();
        }

        return run;
    }

    /// <summary>Steps the leader loop until the move is durable at <paramref name="stage"/>.</summary>
    public async Task<StateRecord> ToStageAsync(string stage)
    {
        var mover = Kit.Mover;
        mover.Report = FakeMoverStatus.Drained(0, (Cache, 0));
        mover.Inventory = new Dictionary<string, long> { [Cache] = 0 };
        return await StepUntilAsync(state => Task.FromResult(state.State == stage && state.Direction == MoverPasses.Forward && state.Durable));
    }

    /// <summary>Steps the leader loop through the done sweep until the state is marked swept and the claim is closed.</summary>
    public async Task<StateRecord> ToSweptAsync()
    {
        await ToStageAsync(KeyMoveStates.Done);
        return await StepUntilAsync(async state => state.State == KeyMoveStates.Done && state.Swept == state.Id && (await ClaimValueAsync())?.Status == ClaimGrammar.Closed);
    }

    /// <summary>Lowers the flag of every node to off and steps the leader loop until the group is durable at off with nothing left to sweep.</summary>
    public async Task<StateRecord> ToOffAsync()
    {
        Kit.Fleet.All(node => node.Fl = 0);
        return await StepUntilAsync(state => Task.FromResult(state.State == KeyMoveStates.Off && state.Durable && state.Field(StateFields.DestinationSweepPending) != state.Id));
    }

    /// <summary>The leader stops and releases its lease, as the node does when its lease loop ends.</summary>
    public async Task StopLeaderAsync()
    {
        var fence = Kit.Fence!;
        (await State.Scripts.LeaseReleaseAsync(fence.Key, fence.Token)).Should().BeTrue();
    }

    public async Task<ClaimValue?> ClaimValueAsync() =>
        ClaimGrammar.Parse((string?)await Two.RawSrc.HashGetAsync(Two.Placement.Claim(RecordSide.Src).Key, ClaimField, CommandFlags.DemandMaster));

    public async ValueTask DisposeAsync()
    {
        try
        {
            await Kit.DisposeAsync();
        }
        finally
        {
            await _claimConnection.DisposeAsync();
        }
    }

    private async Task<StateRecord> StepUntilAsync(Func<StateRecord, Task<bool>> reached)
    {
        StepOutcome? last = null;
        for (var step = 0; step < 80; step++)
        {
            var state = await Kit.StateAsync();
            if (await reached(state))
            {
                return state;
            }

            last = await _driver.StepAsync(Two.Group, CancellationToken.None);
            State.Time.Advance(State.Options.ReplicaLagMax);
        }

        throw new Xunit.Sdk.XunitException($"The format move never reached its target; it is at {(await Kit.StateAsync()).State} after {last?.Plan} {last?.Result}. Alerts: {string.Join(" ", Kit.Alerts.TakeLast(6).Select(a => $"{a.Code}{{{a.Detail}}}"))}");
    }

    // The mover's two clean passes stand in for the pass records its units leave under the connection prefix; the state, the controls and the claim are the library's own.
    private async Task<bool> SweepAsync(string group, StateRecord current, LeaseFence fence, CancellationToken cancellationToken)
    {
        _doneAt ??= State.Time.GetTimestamp();
        if (await _sweep.WorkAsync(group, current, cancellationToken).ConfigureAwait(false) is { } work)
        {
            foreach (var unit in work.Units)
            {
                var pass = State.Names.UnitPass(group, unit.Id, work.Phase, current.Ep);
                await _control.StringSetAsync(pass, PassRecord.Text(current.Id, current.Ep, State.Time.GetElapsedTime(_doneAt.Value).Ticks, 0, ScanSource, work.Plan)).ConfigureAwait(false);
            }
        }

        return await _sweep.CompleteAsync(group, current, fence, cancellationToken).ConfigureAwait(false);
    }
}
