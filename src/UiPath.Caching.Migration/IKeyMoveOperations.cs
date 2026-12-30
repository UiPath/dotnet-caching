using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What an operator does to a key move group: read its status, initialize it, hold and resume it, approve an exception, and inspect its dry run.</summary>
/// <remarks>Registered by <c>UseKeyMove</c>. A group the application did not register throws <see cref="ArgumentException"/>. Every call works on the group's state in Redis; the dry run scans from the node it runs on.</remarks>
public interface IKeyMoveOperations
{
    /// <summary>Completes once the router's library, with its key move node, has started, so the other calls can run; it completes at once when that has already happened. The router may not yet report the library mode.</summary>
    /// <remarks>A bypass flag that is on at start keeps the library from starting while no group has cut over, so the wait lasts until the flag clears or a group cuts over. Once a group has cut over the library starts under the flag, so the wait completes, or reports a failed start, while the router is still in bypass. After 30 seconds of failed starts the wait reports the last failure.</remarks>
    /// <exception cref="OperationCanceledException">The token was cancelled, or the router began to stop before the library started. A stop ends it with a cancelled token that is not the caller's, so a filter on the caller's own token does not match it. After a dispose, a start that came first leaves the call complete; without one it ends with this exception.</exception>
    /// <exception cref="InvalidOperationException">The library did not start within 30 seconds and the last start attempt failed; the inner exception is that failure, and the start is still retried, so the call can be repeated.</exception>
    Task WaitUntilStartedAsync(CancellationToken cancellationToken = default);

    /// <summary>Reads the stored state of <paramref name="group"/>.</summary>
    /// <returns>Null when the group has no key move state yet.</returns>
    Task<KeyMoveStatus?> GetStatusAsync(string group, CancellationToken cancellationToken = default);

    /// <summary>Creates the key move state of <paramref name="group"/> in <see cref="KeyMoveStage.Off"/> with the caches its registration names; a state still in that stage takes the registration's caches again.</summary>
    /// <returns>False when the group cannot initialize or refresh its Off state. An instance move group requires its registration enrollment to initialize.</returns>
    /// <exception cref="InvalidOperationException">The group has a cache registered with no source, which a move cannot start on.</exception>
    Task<bool> InitializeAsync(string group, CancellationToken cancellationToken = default);

    /// <summary>Sends the one first enable of an instance move group: it creates the group's enrollment on both instances and its state in <see cref="KeyMoveStage.Off"/>.</summary>
    /// <remarks>Send it once per group. After both instances lose every record of the group, a second enable cannot be told from the first and starts the move over.</remarks>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.EnableInstanceMove"/>.</param>
    /// <exception cref="ArgumentException">The group is not an instance move group of this application, or the confirm text is not the one the command needs.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveEnableResult> EnableInstanceMoveAsync(string group, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Starts an instance move group over in <see cref="KeyMoveStage.Off"/> after both instances lost every record of it, and records the operator and the reason.</summary>
    /// <remarks>
    /// Data written during the move may be lost. The new state takes an epoch above any a node acts on, so no old writer passes its checks.
    /// The command answers <see cref="KeyMoveEnableResult.Refused"/>, with the reason in a <c>force_init_refused</c> alert, while the node list is unreadable, stale or changed within <c>KeyMove:NodeListStableWindow</c>. A resend must repeat the same operator and reason.
    /// </remarks>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.ForceInitialize"/>.</param>
    /// <exception cref="ArgumentException">The group is not an instance move group of this application, the confirm text is not the one the command needs, or the operator or reason is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveEnableResult> ForceInitializeAsync(string group, string confirm, string operatorId, string reason, CancellationToken cancellationToken = default);

    /// <summary>Rebuilds the lost or rolled back state record of a group from the control records that survive, holds the group there, and records the operator and the reason.</summary>
    /// <remarks>
    /// The stage and the caches come from the records alone; the values are not touched. The answer is <see cref="KeyMoveRebuildResult.Refused"/>, with the reason in a <c>rebuild_refused</c> alert, when the records disagree, a node knows a later stage than they show, or nothing that survives shows the claim of the group or whether its abandon had ended.
    /// The hold is the one <see cref="HoldAsync"/> sets: it keeps the group at the rebuilt stage until <see cref="ResumeAsync"/>, and a step back to the in-place keys still runs.
    /// </remarks>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.RebuildState"/>.</param>
    /// <exception cref="ArgumentException">The group is not a key move group of this application, the confirm text is not the one the command needs, or the operator or reason is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveRebuildResult> RebuildStateAsync(string group, string confirm, string operatorId, string reason, CancellationToken cancellationToken = default);

    /// <summary>Holds the group at its stage until <see cref="ReleaseHoldAsync"/> or <see cref="ResumeAsync"/>; a step back to the in-place keys still runs.</summary>
    /// <param name="reason">Why, as it appears in the status and the alerts.</param>
    /// <returns>False when the group has no state.</returns>
    Task<bool> HoldAsync(string group, string reason, CancellationToken cancellationToken = default);

    /// <summary>Clears the operator's hold and a hold the move set itself.</summary>
    /// <returns>Whether the holds cleared and the keys still awaiting reconciliation.</returns>
    Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default);

    /// <summary>Clears only the operator's hold and leaves a hold the move set itself, such as one for a broken contract.</summary>
    /// <remarks>The operator's hold is the one of <see cref="HoldAsync"/>. A rebuild or a recovery of the state, or a claim conflict, writes its hold in the same place, so this call clears that one too.</remarks>
    /// <returns>Whether the operator's hold is clear, also when none was set; false when the group has no state or its recovery is not published yet. The group can still be held by the move: see <see cref="KeyMoveStatus.AutomaticHold"/>.</returns>
    Task<ContractResumeResult> ReleaseHoldAsync(string group, CancellationToken cancellationToken = default);

    /// <summary>Stores an exception approval for the group’s current state identity.</summary>
    /// <param name="kind">One of <see cref="KeyMoveApprovalKinds"/>.</param>
    /// <param name="confirm">The exact text from <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/>.</param>
    /// <param name="operatorId">Who approves, kept with the approval.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the kind needs, or a text is empty.</exception>
    Task<KeyMoveApproval> ApproveAsync(string group, string kind, string confirm, string operatorId, CancellationToken cancellationToken = default);

    /// <summary>Lets the open instance move go on without a replica of <paramref name="instance"/> confirming its writes, accepting that a failover can lose the last ones.</summary>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.UnconfirmedWrites"/>.</param>
    /// <returns>False when no move is open, when a moving group has a cache that must keep its data, is durable or is not registered by this node, or when the move changed during the call.</returns>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or <paramref name="operatorId"/> is empty.</exception>
    Task<bool> AcceptUnconfirmedWritesAsync(KeyMoveInstance instance, string confirm, string operatorId, CancellationToken cancellationToken = default);

    /// <summary>Stores the consent to skip one consumer group of a drained stream of an instance move group; it holds while the group's position stays.</summary>
    /// <remarks>A group with a consumer active in the last 5 minutes cannot be abandoned, but before Redis 7.2 a live reader of a quiet stream can have no consumer or look idle; abandoning its group costs it missed cache entries only. It works on any node.</remarks>
    /// <param name="stream">The stream name as the <c>drain_pending</c> alert prints it, before <c>held by</c>.</param>
    /// <param name="consumerGroup">The consumer group to skip.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.StreamGroupAbandon"/>.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveApproval> ApproveStreamGroupAbandonAsync(string group, string stream, string consumerGroup, string confirm, string operatorId, CancellationToken cancellationToken = default);

    /// <summary>Stores the consent to delete a drained stream of an instance move group with the entries it still holds; it holds while the stream stays as it is.</summary>
    /// <param name="stream">The stream name as the <c>drain_pending</c> alert prints it, before <c>held by</c>.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.StreamDrainDiscard"/>.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveApproval> ApproveStreamDiscardAsync(string group, string stream, string confirm, string operatorId, CancellationToken cancellationToken = default);

    /// <summary>Runs a diagnostic dry run and stores its report, which never satisfies the start gate: only the leader's own dry run does.</summary>
    /// <param name="reverse">Counts the standard keys for a step back instead; the start of a move does not take that report.</param>
    /// <exception cref="InvalidOperationException">The router's library has not started, or the group has no state.</exception>
    Task<KeyMoveDryRun> RunDryRunAsync(string group, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>Deletes the group's move claim field while it still holds <paramref name="expected"/>, after a move left it behind.</summary>
    /// <remarks>In place the field is the router claim. In an instance move it is the destination mirror, dropped only while the source claim of the same move is idle, or closed with a certificate.</remarks>
    /// <param name="expected">The exact value the field holds, as <see cref="ReadClaimAsync"/> returns it.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveClaimConfirmations.Release"/>.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveClaimResult> ReleaseClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Settles the group's open router claim once its move ended: it writes the end as the claim's certificate, then idles it after a step back or closes it after a finished move.</summary>
    /// <remarks>In place only. An instance move settles its own claim, so the call is refused there.</remarks>
    /// <param name="expected">The exact value the field holds, as <see cref="ReadClaimAsync"/> returns it.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveClaimConfirmations.Certify"/>.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveClaimResult> CertifyClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Reads the group's move claim field that <see cref="ReleaseClaimAsync"/> and <see cref="CertifyClaimAsync"/> act on: the router claim in place, the destination mirror in an instance move.</summary>
    /// <remarks>It answers after a lost state record too, when <see cref="GetStatusAsync"/> returns null.</remarks>
    /// <param name="cancellationToken">Not observed: the read is one bounded Redis call.</param>
    /// <returns>The field's exact value, or null when the field is absent or the router keeps no claim for the group.</returns>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<string?> ReadClaimAsync(string group, CancellationToken cancellationToken = default);
}
