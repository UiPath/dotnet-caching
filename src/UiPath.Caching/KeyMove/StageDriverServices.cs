namespace UiPath.Caching.KeyMove;

/// <param name="HoldsLease">True while this node holds the group's leader lease; a node that lost it writes nothing.</param>
/// <param name="Fence">The lease fence of a group, carried by every leader mutation that accepts one, so the server refuses a leader whose lease was taken over.</param>
/// <param name="Upkeep">Rebuilds control records when the managed cache set changes.</param>
/// <param name="Retire">The retire gate; without it the reverse stays in returning.</param>
/// <param name="Sweeper">Runs the retire sweep of the markers of the retiring generation in returning.</param>
/// <param name="Sets">The drained side of the set caches, for C9, the receiving-side checks and the approved discard.</param>
/// <param name="Streams">Retires the streams of an instance group on their drained side before the close.</param>
/// <param name="Pause">The durability probe and automatic hold of an instance move, run every leader pass before the step decides.</param>
/// <param name="Gates">The gate input of an instance move; without it an instance group takes no claim and no gated transition.</param>
/// <param name="Groups">The node's per-group gate, which keeps a step apart from a bootstrap of the same group; a step skips its turn while the gate is taken.</param>
/// <param name="Alert">Told of every alert the first time it appears and again after <c>RepeatAlertAfter</c>.</param>
internal sealed record StageDriverServices(
    StateStore Store,
    MoveScripts Scripts,
    MoveKeyNames Names,
    ITransitionSequence Sequence,
    PreflightChecker Preflight,
    BarrierLedger Ledger,
    IAdvertSource Adverts,
    IGroupFacts Facts,
    IMoveClaim Claim,
    IGroupDataOps Data,
    IMoverStatus Mover,
    Func<string, bool> HoldsLease,
    GroupStateMonitor? Monitor = null,
    string? OwnScope = null,
    Action<KeyMoveAlert>? Alert = null,
    Func<string, LeaseFence?>? Fence = null,
    IControlUpkeep? Upkeep = null,
    RetireGate? Retire = null,
    MarkerSweeper? Sweeper = null,
    Func<StateStore, string, string, LeaseFence, CancellationToken, Task<bool>>? DryRun = null,
    Func<string, StateRecord, LeaseFence, CancellationToken, Task<bool>>? CompleteSweep = null,
    Func<string, IReadOnlyList<string>>? SourceLayoutScripts = null,
    Func<string, bool>? HoldsDrainCaches = null,
    ISetDrain? Sets = null,
    InstanceMovePass? Pause = null,
    InstanceStreamDrain? Streams = null,
    InstanceGateInputs? Gates = null,
    GroupGate? Groups = null);
