namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The token-fenced claim of a move group. Mutations belong to the lease holder.</summary>
internal interface IMoveClaim
{
    /// <summary>Whether the router sequence must bind publication to the marker's generation.</summary>
    bool BindsPublication { get; }

    /// <summary>Returns the unfinished acquisition token when one exists, so a retry can recognize a pend whose reply was lost.</summary>
    Task<string?> AcquireTokenAsync(string group, LeaseFence? fence, CancellationToken cancellationToken) => Task.FromResult<string?>(MoveScripts.NewNonce());

    /// <summary>Reconciles the claim with the state read by the leader.</summary>
    Task<ClaimOutcome> RefreshAsync(string group, StateRecord? state, LeaseFence? fence, CancellationToken cancellationToken) => Task.FromResult(ClaimOutcome.Done);

    /// <summary>Whether a bound publication can fence the claim: the claim and the group state must share one primary.</summary>
    Task<bool> CanBindPublicationAsync(string group, CancellationToken cancellationToken) => Task.FromResult(true);

    /// <summary>Returns a resumable stop when the marker proof fails the claim guard.</summary>
    Task<TransitionResult?> CommitGuardAsync(string group, string token, ConnectionProof? marker, CancellationToken cancellationToken) => Task.FromResult<TransitionResult?>(null);

    /// <summary>CLAIMPEND with an ownership token, before TRANSIT.</summary>
    Task<ClaimOutcome> PendAsync(string group, string token, string descriptor, LeaseFence? fence, CancellationToken cancellationToken);

    /// <summary>CLAIMOPEN before COMMIT; <paramref name="restore"/> recreates a missing field of a live move.</summary>
    Task<ClaimOutcome> OpenAsync(string group, string token, bool restore, LeaseFence? fence, CancellationToken cancellationToken);

    /// <summary>Reopens a closed claim, the first step of the abandon from done to off.</summary>
    Task<ClaimOutcome> ReopenAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken);

    /// <summary>CLAIMREL with the certificate (<paramref name="ep"/>, <paramref name="terminal"/>).</summary>
    Task<ClaimOutcome> CertifyAsync(string group, string token, long ep, string terminal, LeaseFence? fence, CancellationToken cancellationToken);

    /// <summary>CLAIMREL idle, after the certificate and the state's copy of it, or alone for a claim that never opened.</summary>
    Task<ClaimOutcome> ReleaseIdleAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken);

    Task<ClaimStatus> StatusAsync(string group, string token, CancellationToken cancellationToken);

    /// <summary>Restores the surviving claim before abandoning an unpublished start.</summary>
    Task<bool> ReconcileAbandonAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) => Task.FromResult(false);

    /// <summary>Deletes this move's own pend of <paramref name="token"/> after a gate refused the start it was taken for.</summary>
    Task<bool> ReleasePendAsync(string group, string token, CancellationToken cancellationToken) => Task.FromResult(true);

    /// <summary>Gives the marks of the move their expiry while no group moves; nothing where the claim keeps no mark. False while the claim of the group stands or cannot be read.</summary>
    Task<bool> ExpireMarksAsync(string group, CancellationToken cancellationToken) => Task.FromResult(true);
}
