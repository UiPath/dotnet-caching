using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The runtime a test hands the client: the state is whatever the test sets, the gate is the real one, and the parts are the real ones or, for a test that never sends a command, detached.
internal sealed class InstanceMoveRuntimeStub : IInstanceMoveRuntime
{
    private static readonly SideCapabilities Offline = new([], ScanMode.PerShard, false, [], []);

    private InstanceCommitCheck? _commits;

    public EpochGate Gate { get; } = new();

    public StateRecord? Current { get; set; }

    // False leaves the gate where the test put it, so a test chooses whether the gate or the state is ahead.
    public bool SwitchesGate { get; set; } = true;

    public InstanceWitness Witness { get; init; } = null!;

    public InstanceWriter Writer { get; init; } = null!;

    public InstanceSourceBreaker Breaker { get; init; } = null!;

    public InstanceFenceClock Fences => field ??= new InstanceFenceClock(Time, TimeSpan.FromSeconds(10));

    public InstancePromotionOptions Promotion { get; init; } = new(InstanceWriter.FenceLife, InstancePromotionOptions.DefaultCaptureToSnapshotMax);

    public bool Agrees { get; set; }

    // The node has not read the group's state yet.
    public bool NoAnswer { get; set; }

    // How long a refused write may wait for a pending state.
    public TimeSpan WaitLeft { get; set; } = TimeSpan.FromSeconds(10);

    public int CatchUps { get; private set; }

    // The node's state reads: a catch-up reads the state, and a test may count a poll.
    public long StateReads { get; set; }

    public TimeProvider Time { get; init; } = new ManualTimeProvider(DateTimeOffset.UnixEpoch);

    // A state the node moves to between a read's view of the state and its admission.
    public Action? Admitting { get; set; }

    // What the node's state read finds when a read catches up, such as a state a transition wrote meanwhile.
    public Func<Task>? CatchingUp { get; set; }

    // The database, scripts and names of each instance, for a set cache; a test that moves no set sets none.
    public Func<RecordSide, KeyMoveData> Data { get; set; } = _ => throw new InvalidOperationException("The stub has no data for a set cache.");

    // Parts that reach no server, each side of the witness and of the writer on a connection of its own, or on one shared connection; a test may give the writer's database.
    public static InstanceMoveRuntimeStub Detached(TimeProvider time, bool sharedConnection = false, InstanceSourceBreaker? source = null, IDatabase? writes = null)
    {
        var reads = Database<Inert>();
        var effects = writes ?? (sharedConnection ? reads : Database<Inert>());
        var breaker = source ?? new InstanceSourceBreaker(new InstanceSourceBreakerOptions(), time, _ => Task.CompletedTask);
        var witness = new InstanceWitness(null!, _ => new MoveScripts(reads, true, null), null!, time);
        var placement = new MovePlacement(MoveViews.Create(effects, effects, string.Empty), "app", "lib:", Offline, Offline, dstCluster: false);
        var writer = new InstanceWriter(new InstanceWitness(placement, _ => new MoveScripts(effects, true, null), null!, time), breaker, TimeSpan.FromHours(1));
        return new InstanceMoveRuntimeStub { Witness = witness, Writer = writer, Breaker = breaker, Time = time };
    }

    // A stub whose data is a placeholder that no command reaches.
    public InstanceMoveRuntimeStub WithData()
    {
        Data = _ => new KeyMoveData(null!, null!, null!, () => 0, () => true);
        return this;
    }

    public bool ControlsAgree(string group, string id) => Agrees;

    public KeyMoveData DataOf(RecordSide side) => Data(side);

    public StateRecord? State(string group) => Current;

    public bool Unanswered(string group) => NoAnswer;

    public InstanceCommitCheck CommitCheck(string group) => _commits ??= new InstanceCommitCheck(Time, () => StateReads);

    public TimeSpan WriteWait(string group) => WaitLeft;

    public InstanceAdmission? Admit(string group)
    {
        if (SwitchesGate && Current is { } current)
        {
            Gate.Switch(group, current.Ep, current.Id);
        }

        return InstanceAdmission.Enter(Gate, State, group);
    }

    // A read is admitted under the durable state a pending one leaves, which the gate shows, as the ack tick switches it to the identity the node acts under.
    public InstanceAdmission? AdmitRead(string group)
    {
        Admitting?.Invoke();
        if (SwitchesGate && InstanceAdmission.ReadState(Current) is { } acting)
        {
            Gate.Switch(group, acting.Ep, acting.Id);
        }

        return InstanceAdmission.Enter(Gate, _ => InstanceAdmission.ReadState(Current), group);
    }

    public async Task CatchUpAsync(string group, CancellationToken cancellationToken)
    {
        CatchUps++;
        StateReads++;
        if (CatchingUp is { } catchingUp)
        {
            await catchingUp();
        }

        if (InstanceAdmission.ReadState(Current) is { } acting)
        {
            Gate.Switch(group, acting.Ep, acting.Id);
        }
    }

    internal static IDatabase Database<TProxy>()
        where TProxy : Inert
    {
        var database = DispatchProxy.Create<IDatabase, TProxy>();
        ((Inert)(object)database).Multiplexer = DispatchProxy.Create<IConnectionMultiplexer, Inert>();
        return database;
    }

    // Answers nothing but the connection it belongs to.
    internal class Inert : DispatchProxy
    {
        public object? Multiplexer { get; set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name == $"get_{nameof(IDatabase.Multiplexer)}" ? Multiplexer : null;
    }
}
