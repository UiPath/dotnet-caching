using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The runtime a test hands the client: the state is whatever the test sets, the gate is the real one, and the parts are the real ones or, for a test that never sends a command, detached.
internal sealed class InstanceMoveRuntimeStub : IInstanceMoveRuntime
{
    public EpochGate Gate { get; } = new();

    public StateRecord? Current { get; set; }

    // False leaves the gate where the test put it, so a test chooses whether the gate or the state is ahead.
    public bool SwitchesGate { get; set; } = true;

    public InstanceWitness Witness { get; init; } = null!;

    public InstanceWriter Writer { get; init; } = null!;

    public InstanceSourceBreaker Breaker { get; init; } = null!;

    public bool Agrees { get; set; }

    // The database, scripts and names of each instance, for a set cache; a test that moves no set sets none.
    public Func<RecordSide, KeyMoveData> Data { get; set; } = _ => throw new InvalidOperationException("The stub has no data for a set cache.");

    // Parts that reach no server, each side of the witness and of the writer on a connection of its own, or on one shared connection.
    public static InstanceMoveRuntimeStub Detached(TimeProvider time, bool sharedConnection = false, InstanceSourceBreaker? source = null)
    {
        var reads = Database();
        var effects = sharedConnection ? reads : Database();
        var breaker = source ?? new InstanceSourceBreaker(new InstanceSourceBreakerOptions(), time, _ => Task.CompletedTask);
        var witness = new InstanceWitness(null!, _ => new MoveScripts(reads, true, null), null!, time);
        var writer = new InstanceWriter(new InstanceWitness(null!, _ => new MoveScripts(effects, true, null), null!, time), breaker, TimeSpan.FromHours(1));
        return new InstanceMoveRuntimeStub { Witness = witness, Writer = writer, Breaker = breaker };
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

    public InstanceAdmission? Admit(string group)
    {
        if (SwitchesGate && Current is { } current)
        {
            Gate.Switch(group, current.Ep, current.Id);
        }

        return InstanceAdmission.Enter(Gate, State, group);
    }

    private static IDatabase Database()
    {
        var database = DispatchProxy.Create<IDatabase, Inert>();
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
