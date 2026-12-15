namespace UiPath.Caching.Migration.KeyMove;

internal sealed record SequenceOptions(
    bool SkipBarriers = false,
    string Release = "",
    bool SkipAtOnce = false,
    bool WayBack = false,
    BarrierLedger? Ledger = null,
    Func<bool>? HoldsLease = null,
    LeaseFence? Fence = null,
    Func<CancellationToken, Task<TransitionResult?>>? BeforeCommit = null,
    Func<CancellationToken, Task<TransitionResult?>>? BeforeDurable = null,
    Func<ConnectionProof?, CancellationToken, Task<TransitionResult?>>? AfterMarker = null,
    bool? ContractJournalAvailable = null,
    bool BindClaimPublication = false,
    Func<RecordSide, int, CancellationToken, Task<WitnessRepairInventory>>? ReadWitnessRepairInventory = null)
{
    public InstanceGateApproval? GateApproval { get; init; }

    /// <summary>The epoch floor a force init read once at its start; the forced bootstrap spends its enrollment only above it.</summary>
    public long? ForcedFloor { get; init; }

    /// <summary>Re-evaluates the gates against the stored pending state when taking over a transition.</summary>
    public Func<string, StateRecord, CancellationToken, Task<InstanceGateDecision>>? RecheckInstanceGate { get; init; }
}
