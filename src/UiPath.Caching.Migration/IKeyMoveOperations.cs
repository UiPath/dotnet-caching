using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What an operator does to a key move group: read its status, initialize it, hold and resume it, approve an exception, and inspect its dry run.</summary>
/// <remarks>
/// Registered by <c>UseKeyMove</c> with at least one group. A group the application did not register throws <see cref="ArgumentException"/>. Every call works on the group's state in Redis, so it gives the same answer on every node of the application;
/// the dry run scans from the node it runs on. Normal stage progression follows the stage flag of <c>UseKeyMove</c>.
/// </remarks>
public interface IKeyMoveOperations
{
    /// <summary>Completes once the router's library, with its key move node, has started, so the other calls can run; it completes at once when that has already happened. The router may not yet report the library mode.</summary>
    /// <remarks>A bypass flag that is on at start keeps the library from starting, so the wait lasts until the flag clears. While starts fail, the wait reports the last failure after 30 seconds, unless a bypass flag has stopped the attempts since. A wait of 30 seconds with no failed attempt, a start that hangs or a flag that is on, is logged as a Warning and goes on.</remarks>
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
    /// <param name="group">An instance move group.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.EnableInstanceMove"/>.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="ArgumentException">The group is not an instance move group of this application, or the confirm text is not the one the command needs.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveEnableResult> EnableInstanceMoveAsync(string group, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Starts an instance move group over in <see cref="KeyMoveStage.Off"/> after both instances lost every record of it, and records the operator and the reason.</summary>
    /// <remarks>
    /// Data written during the move may be lost. The new state takes an epoch above the highest one this node acts on or any node of the node list acknowledges for the group, and never below the server clock, so no old writer passes its checks.
    /// A node that has never known a state of the group adds no epoch; when every node that lists the group is such a node, the epoch is the server clock's, as for a first enable.
    /// The command answers <see cref="KeyMoveEnableResult.Refused"/>, with the reason in a <c>force_init_refused</c> alert, while the node list is unreadable, empty, stale or has changed within <c>KeyMove:NodeListStableWindow</c>, while a node that lists the group knew a state and acknowledges no identity, while no node acts on an epoch of the group, or while a control record of the group survives.
    /// This node samples the node list at each lease renewal while the group has no state and at each send, so a send on a node list it has not watched for the window yet is refused and a resend after the window goes on.
    /// A durable state answers <see cref="KeyMoveEnableResult.AlreadyEnabled"/>, another node than the group's leader answers <see cref="KeyMoveEnableResult.LeaseBusy"/>, and a surviving enrollment pair is replaced.
    /// A resend must repeat the same operator and reason: it finishes a pending forced Off, and one with other texts is refused.
    /// If the floor rose above a pending forced Off since its first send, a resend with the same texts drops it and starts over above the floor; one that began its commit or holds a repair or quarantine is kept.
    /// </remarks>
    /// <param name="group">An instance move group.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/> returns for <see cref="KeyMoveApprovalKinds.ForceInitialize"/>.</param>
    /// <param name="operatorId">Who sends the command.</param>
    /// <param name="reason">Why the group starts over.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="ArgumentException">The group is not an instance move group of this application, the confirm text is not the one the command needs, or the operator or reason is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveEnableResult> ForceInitializeAsync(string group, string confirm, string operatorId, string reason, CancellationToken cancellationToken = default);

    /// <summary>Holds the group at its stage until <see cref="ResumeAsync"/>; a step back to the in-place keys still runs.</summary>
    /// <param name="group">The group.</param>
    /// <param name="reason">Why, as it appears in the status and the alerts.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>False when the group has no state.</returns>
    Task<bool> HoldAsync(string group, string reason, CancellationToken cancellationToken = default);

    /// <summary>Clears the operator's hold and a hold the move set itself.</summary>
    /// <returns>Whether the holds cleared and the keys still awaiting reconciliation.</returns>
    Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default);

    /// <summary>Stores an exception approval for the group’s current state identity.</summary>
    /// <param name="group">The group.</param>
    /// <param name="kind">One of <see cref="KeyMoveApprovalKinds"/>.</param>
    /// <param name="confirm">The exact text from <see cref="KeyMoveApprovalKinds.ConfirmTextOf"/>.</param>
    /// <param name="operatorId">Who approves, kept with the approval.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the kind needs, or a text is empty.</exception>
    Task<KeyMoveApproval> ApproveAsync(string group, string kind, string confirm, string operatorId, CancellationToken cancellationToken = default);

    /// <summary>Runs a diagnostic dry run and stores its report. The leader runs a forward dry run when the start gates need a current report.</summary>
    /// <param name="group">The group.</param>
    /// <param name="reverse">Counts the standard keys for a step back instead; the start of a move does not take that report.</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    /// <exception cref="InvalidOperationException">The router's library has not started, or the group has no state.</exception>
    Task<KeyMoveDryRun> RunDryRunAsync(string group, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>Deletes the group's move claim field while it still holds <paramref name="expected"/>, after a move left it behind.</summary>
    /// <remarks>In place the field is the router claim. In an instance move it is the destination mirror, dropped only while the source claim of the same move is idle, or closed with a certificate.</remarks>
    /// <param name="group">The group.</param>
    /// <param name="expected">The exact value the field holds, as <see cref="ReadClaimAsync"/> returns it.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveClaimConfirmations.Release"/>.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveClaimResult> ReleaseClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Settles the group's open router claim once its move ended: it writes the end as the claim's certificate, then idles it after a step back or closes it after a finished move.</summary>
    /// <remarks>In place only. An instance move settles its own claim, so the call is refused there.</remarks>
    /// <param name="group">The group.</param>
    /// <param name="expected">The exact value the field holds, as <see cref="ReadClaimAsync"/> returns it.</param>
    /// <param name="confirm">The exact text <see cref="KeyMoveClaimConfirmations.Certify"/>.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="ArgumentException">The confirm text is not the one the command needs, or a text is empty.</exception>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<KeyMoveClaimResult> CertifyClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default);

    /// <summary>Reads the group's move claim field that <see cref="ReleaseClaimAsync"/> and <see cref="CertifyClaimAsync"/> act on: the router claim in place, the destination mirror in an instance move.</summary>
    /// <remarks>It answers after a lost state record too, when <see cref="GetStatusAsync"/> returns null.</remarks>
    /// <param name="group">The group.</param>
    /// <param name="cancellationToken">Not observed: the read is one bounded Redis call.</param>
    /// <returns>The field's exact value, or null when the field is absent or the router keeps no claim for the group.</returns>
    /// <exception cref="InvalidOperationException">The router's library has not started.</exception>
    Task<string?> ReadClaimAsync(string group, CancellationToken cancellationToken = default);
}
