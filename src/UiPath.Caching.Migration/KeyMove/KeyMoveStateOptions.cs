namespace UiPath.Caching.Migration.KeyMove;

internal sealed record KeyMoveStateOptions
{
    internal static readonly TimeSpan DefaultClockSkewBound = TimeSpan.FromSeconds(2);

    internal static readonly TimeSpan DefaultClockSkewCheckInterval = TimeSpan.FromSeconds(30);

    /// <summary>1 to wait for a replica at every barrier, 0 for none; the server barrier waits for exactly one replica, so no other count is accepted.</summary>
    public int StateWaitReplicas
    {
        get;
        init => field = value is 0 or 1
            ? value
            : throw new ArgumentOutOfRangeException(nameof(StateWaitReplicas), value, "The state barrier waits for one replica (WAIT 1); StateWaitReplicas can only be 0 or 1.");
    } = 1;

    /// <summary>How many times a barrier is tried in all, each on a replaced connection after the first.</summary>
    public int BarrierRetries { get; init; } = 3;

    public TimeSpan BarrierWait { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Replicas configured for each master (<c>KeyMove:ExpectedReplicasPerMaster</c>); null reads them from the cluster topology, and a standalone server then has no count.</summary>
    public int? ExpectedReplicasPerMaster { get; init; }

    /// <summary>The count comes from <c>KeyMove:ExpectedReplicasPerMaster</c>, so a primary with more connected replicas than that blocks a start (<c>replicas_mismatch</c>).</summary>
    public bool ExpectedReplicasFromSettings { get; init; }

    /// <summary>The count of the source of an instance move (<c>InstanceMove:Source:ExpectedReplicasPerMaster</c>); null takes <see cref="ExpectedReplicasPerMaster"/>.</summary>
    public int? SourceExpectedReplicasPerMaster { get; init; }

    /// <summary>The count of the destination of an instance move (<c>InstanceMove:Destination:ExpectedReplicasPerMaster</c>); null takes <see cref="ExpectedReplicasPerMaster"/>.</summary>
    public int? DestinationExpectedReplicasPerMaster { get; init; }

    /// <summary>The bound of the Dst health read that runs immediately before the first Src write of a transition (<c>dst_preflight</c>); a read that exceeds it fails the step, which waits.</summary>
    public TimeSpan DstPreflightTimeout { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>How long a pending claim whose token the state does not show (<c>ct</c>) stays unchanged before the leader releases it to idle (the leader's monotonic clock).</summary>
    public TimeSpan ClaimPendHold { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>The markers a control record may hold before a first marked write is refused, until the capacity budget sets limits per slot; the transition writes it into the records.</summary>
    public int MarkerLimit { get; init; } = 1024;

    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(2);

    public TimeSpan SlowPollInterval { get; init; } = TimeSpan.FromSeconds(60);

    public TimeSpan RetryInterval { get; init; } = TimeSpan.FromSeconds(2);

    public TimeSpan MaxSnapshotAge { get; init; } = TimeSpan.FromSeconds(60);

    public TimeSpan StartupWait { get; init; } = TimeSpan.FromSeconds(5);

    public TimeSpan TransitionWait { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a replica may lag behind its primary; the drain check takes its confirming primary inventory only this long after the mover's passes were seen to be clean.</summary>
    public TimeSpan ReplicaLagMax { get; init; } = TimeSpan.FromSeconds(30);

    public TimeSpan SweepPendingAlert { get; init; } = TimeSpan.FromHours(6);

    /// <summary>How far a server's clock may be from this node's, uncertainty of the reading included, before the check alerts and a start is refused; it never blocks writes, and skew past the bound can only add extra markers. <see cref="Timeout.InfiniteTimeSpan"/> turns the check off.</summary>
    public TimeSpan ClockSkewBound { get; init; } = DefaultClockSkewBound;

    /// <summary>How often the skew check reads the clock of every connected server, 30 s when null; it only alerts.</summary>
    public TimeSpan? ClockSkewCheckInterval { get; init; }

    public TimeSpan LeaseTtl { get; init; } = TimeSpan.FromSeconds(30);

    public TimeSpan LeaseRenewInterval { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a current marker may stand before the leader takes its writer to be gone: longer than a marked set can still apply (its deadline and the clock bound).</summary>
    public TimeSpan MarkerOrphanAfter { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long one attempt of the retire gate scans before it returns and resumes at its cursor on the next.</summary>
    public TimeSpan RetireDiscoveryBudget { get; init; } = TimeSpan.FromSeconds(2);

    public TimeSpan UpkeepInterval { get; init; } = TimeSpan.FromSeconds(60);

    public TimeSpan ClearLockTtl { get; init; } = TimeSpan.FromSeconds(120);

    public TimeSpan ClearLockRenewInterval { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>How many times a Clear closes the gates and sweeps again when a transition replaced the gates during the sweep.</summary>
    public int ClearRetries { get; init; } = 3;

    /// <summary>A gate closed for longer than this raises <c>gate_stuck</c>.</summary>
    public TimeSpan GateStuckAfter { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>How long a master that failed a barrier counts as failing for the way back.</summary>
    public TimeSpan BarrierFailureWindow { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>The <c>maxmemory-policy</c> the operator states in configuration (<c>KeyMove:EvictionPolicy</c>); it counts only when the server tells neither by <c>CONFIG GET</c> nor by <c>INFO memory</c>, and a policy the server reports that differs from it blocks a start.</summary>
    public string? EvictionPolicy { get; init; }

    /// <summary>How a move notices a failover (<c>KeyMove:FailoverEvidence</c>): <see cref="FailoverEvidence.Strong"/> only where both servers give it.</summary>
    public FailoverEvidence FailoverEvidence { get; init; }

    public bool ClockSkewChecked => ClockSkewBound != Timeout.InfiniteTimeSpan;

    public TimeSpan ClockSkewInterval => ClockSkewCheckInterval ?? DefaultClockSkewCheckInterval;

    /// <summary>Each read of a server's clock gives up after this.</summary>
    public TimeSpan ClockSkewReadTimeout => ClockSkewInterval / 2;

    /// <summary>The options as one side of an instance move reads them: its own replica count before the shared one.</summary>
    public KeyMoveStateOptions For(RecordSide side)
    {
        var own = side == RecordSide.Src ? SourceExpectedReplicasPerMaster : DestinationExpectedReplicasPerMaster;
        return own is null ? this : this with { ExpectedReplicasPerMaster = own, ExpectedReplicasFromSettings = true };
    }

    /// <summary>The age beyond which a snapshot is stale: <see cref="MaxSnapshotAge"/>, or three polls when that is longer.</summary>
    public TimeSpan StaleAfter(TimeSpan pollInterval) => TimeSpan.FromTicks(Math.Max(MaxSnapshotAge.Ticks, pollInterval.Ticks * 3));
}
