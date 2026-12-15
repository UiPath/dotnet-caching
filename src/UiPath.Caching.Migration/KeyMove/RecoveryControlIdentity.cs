namespace UiPath.Caching.Migration.KeyMove;

internal sealed record RecoveryControlIdentity(bool Present, string? Epoch, string? Id, string? Durable, string? Repair, string? Quarantine, string? Release)
{
    public static RecoveryControlIdentity Absent { get; } = new(false, null, null, null, null, null, null);

    public bool CanReinstall => this is { Present: true, Durable: "1", Repair: null, Quarantine: null, Release: null };

    public static RecoveryControlIdentity From(IReadOnlyDictionary<string, string> fields) => fields.Count == 0 ? Absent :
        new(
            true,
            fields.GetValueOrDefault(StateFields.Ep),
            fields.GetValueOrDefault(StateFields.Id),
            fields.GetValueOrDefault(StateFields.Durable),
            fields.GetValueOrDefault(InstanceWitness.RepairIdentity),
            fields.GetValueOrDefault(StateFields.WitnessQuarantine),
            fields.GetValueOrDefault(StateFields.WitnessQuarantineRelease));

    public bool IsQuarantinePredecessor(string id, string epoch) =>
        this is { Present: true, Durable: "0", Quarantine: null, Release: null } && Id == id && Repair == id && Epoch == epoch;

    public string?[] Fields() => [Epoch, Id, Durable, Repair, Quarantine, Release];
}
