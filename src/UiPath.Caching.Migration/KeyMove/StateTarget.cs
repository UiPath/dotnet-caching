namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What TRANSIT writes: the target state with its new identity and the last committed state; the optional fields are written only when given.</summary>
internal sealed record StateTarget(
    string State,
    string Direction,
    int NPop,
    long Ep,
    string Id,
    string Prev,
    long UpdatedAt,
    long? MoveId = null,
    string? Claim = null,
    (string Caches, string CacheSet)? Caches = null,
    string? Move = null,
    string? Release = null,
    string? HoldOp = null,
    IReadOnlyList<string>? Clear = null,
    IReadOnlyList<(string Field, string Value)>? Set = null,
    bool UnprovenWitnessExit = false,
    bool NamedRecovery = false,
    bool Recovery = false,
    bool UnprovenWitnessRepair = false,
    bool QuarantineWitnessRepair = false,
    string? ReleaseWitnessQuarantine = null,
    RecoveryAdmission? Admission = null);
