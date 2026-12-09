using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class InstanceMoveClaim(ClaimStore src, ClaimStore dstMirror, IGenerationSource generations, TimeProvider time, KeyMoveStateOptions options, Func<string, bool> holdsLease, Action<string, string, string>? alert, IAcquisitionTokens? tokens = null) : IMoveClaim
{
    public const string Descriptor = "inst";

    private const string ClaimConflict = "claim_conflict";
    private const string ClaimPendUncertain = "claim_pend_uncertain";
    private const string AuthorityKind = "im:";
    private const string MirrorKind = "imd:";

    private readonly InstanceClaimEvidence _evidence = new(src, dstMirror, generations);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string Group, string Token), GenerationPair> _opened = new();

    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string Group, string Token), long> _uncertain = new();

    private enum SrcPend
    {
        Applied,
        NotApplied,
        Uncertain,
    }

    // The instance sequence runs its own two-primary publication guard.
    public bool BindsPublication => false;

    public static ClaimOutcome Map(ClaimResult result) => result.Code switch
    {
        ClaimCodes.Done or ClaimCodes.AlreadyDone => result.Durability switch
        {
            ClaimDurability.Confirmed or ClaimDurability.NoReplica or ClaimDurability.NotRequested => ClaimOutcome.Done,
            ClaimDurability.NotConfirmed => ClaimOutcome.DoneUnconfirmed,
            _ => ClaimOutcome.Failed,
        },
        ClaimCodes.Refused or ClaimCodes.OtherGroup or ClaimCodes.OtherMove or ClaimCodes.TokenSpent or ClaimCodes.PendRevisionChanged => ClaimOutcome.Refused,
        _ => ClaimOutcome.Failed,
    };

    public async Task<string?> AcquireTokenAsync(string group, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (tokens is null)
        {
            return MoveScripts.NewNonce();
        }

        if (LeaseLost(group))
        {
            return null;
        }

        try
        {
            if (await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } stored)
            {
                return stored.Token;
            }

            var fresh = MoveScripts.NewNonce();
            return await tokens.WriteAsync(group, fresh, fence, cancellationToken).ConfigureAwait(false) ? fresh : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    public async Task<TransitionResult?> CommitGuardAsync(string group, string token, ConnectionProof? marker, CancellationToken cancellationToken)
    {
        if (_opened.TryGetValue((group, token), out var held) && marker is { } proof && held.Dst.Includes(proof.RunId, proof.ReplicationId)
            && await CheckPairAsync(group, token, held, open: true, cancellationToken).ConfigureAwait(false) == ClaimOutcome.Done)
        {
            return null;
        }

        alert?.Invoke(group, KeyMoveGateIds.MirrorRepairPending, "the claim generations changed before commit or the destination marker could not be verified");
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "both claim generations and the destination commit marker must agree");
    }

    public async Task<ClaimOutcome> PendAsync(string group, string token, string descriptor, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (LeaseLost(group))
        {
            return ClaimOutcome.Failed;
        }

        if (await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return PendUnavailable(group, "the claim generations could not be read");
        }

        // Capture both PEND revisions before confirming ownership or sending either command.
        var (owns, earlierSend, sourceRevision, mirrorRevision) = await CheckAcquisitionAsync(group, token, fence, cancellationToken).ConfigureAwait(false);
        if (!owns)
        {
            return ClaimOutcome.Failed;
        }

        var (mirror, repeated) = await MirrorPendAsync(group, token, mirrorRevision, earlierSend, fence, cancellationToken).ConfigureAwait(false);
        if (mirror != ClaimOutcome.Done)
        {
            return mirror;
        }

        var pendingMirror = new ClaimValue(ClaimGrammar.Pending, token, Descriptor, string.Empty);
        if (!await _evidence.ShowsMirrorPendAsync(MirrorKind + group, pendingMirror, before.Dst, cancellationToken).ConfigureAwait(false))
        {
            return PendUnavailable(group, "the Dst mirror PEND could not be read back in its generation");
        }

        // Store the uncertainty mark before Src PEND so a retry can account for a write whose reply was lost.
        if (tokens is not null && !await tokens.MarkSrcUncertainAsync(group, fence, cancellationToken).ConfigureAwait(false))
        {
            return PendUnavailable(group, "the mark that a Src pend may exist could not be stored");
        }

        var (outcome, applied) = await SrcPendAsync(group, token, sourceRevision, cancellationToken).ConfigureAwait(false);
        if (outcome != ClaimOutcome.Done)
        {
            outcome = await ReconcilePendAsync(group, token, fence, outcome, earlierSend || repeated || applied == SrcPend.Uncertain, cancellationToken).ConfigureAwait(false);
        }

        if (outcome != ClaimOutcome.Done)
        {
            return outcome;
        }

        _uncertain.TryRemove((group, token), out _);
        var observed = await CheckPairAsync(group, token, before, open: false, cancellationToken).ConfigureAwait(false);
        if (observed != ClaimOutcome.Done)
        {
            alert?.Invoke(group, observed == ClaimOutcome.Refused ? ClaimConflict : ClaimPendUncertain, "the claims could not be verified after PEND");
        }

        return observed;
    }

    public async Task<ClaimOutcome> OpenAsync(string group, string token, bool restore, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (LeaseLost(group))
        {
            return ClaimOutcome.Failed;
        }

        var before = await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false);
        var repair = _opened.TryGetValue((group, token), out var held) && before != held;
        if (before is not { } generation)
        {
            return OpenUnavailable(group, repair, "the claim generations could not be read");
        }

        var outcome = await OpenSourceAsync(group, token, restore, fence, generation, cancellationToken).ConfigureAwait(false);
        return outcome == ClaimOutcome.Done
            ? await OpenMirrorAsync(group, token, generation, restore, repair, cancellationToken).ConfigureAwait(false)
            : outcome;
    }

    public Task<ClaimOutcome> ReopenAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) => Task.FromResult(ClaimOutcome.Failed);

    public Task<ClaimOutcome> CertifyAsync(string group, string token, long ep, string terminal, LeaseFence? fence, CancellationToken cancellationToken)
    {
        var swept = terminal == KeyMoveStates.Done;
        return StepAsync(group, () => src.CertifyAsync(AuthorityKind + group, token, ep, swept, confirm: false), () => dstMirror.CertifyAsync(MirrorKind + group, token, ep, swept, confirm: false), cancellationToken);
    }

    public Task<ClaimOutcome> ReleaseIdleAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) =>
        SettleAsync(group, token, ClaimGrammar.Idle, cancellationToken);

    public Task<ClaimOutcome> CloseAsync(string group, string token, CancellationToken cancellationToken) =>
        SettleAsync(group, token, ClaimGrammar.Closed, cancellationToken);

    public async Task<ClaimOutcome> RecoverIdleAsync(string group, string token, string certificate, Func<CancellationToken, Task<bool>> stillOff, CancellationToken cancellationToken)
    {
        if (LeaseLost(group) ||
            await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } generation ||
            await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair ||
            pair.Src.Malformed || pair.Dst.Malformed)
        {
            return ClaimOutcome.Failed;
        }

        var srcField = AuthorityKind + group;
        var dstField = MirrorKind + group;
        var left = pair.Src.Moves.GetValueOrDefault(srcField);
        var right = pair.Dst.Moves.GetValueOrDefault(dstField);
        var olderSource = InstanceClaimEvidence.IsOlderIdle(left, token) && certificate.Length > 0 &&
            right is { Descriptor: Descriptor, Status: ClaimGrammar.Open or ClaimGrammar.Idle } && right.Token == token && right.Cert == certificate;
        if ((!olderSource && !CanRecoverOff(left, token, certificate)) || !CanRecoverOff(right, token, certificate) ||
            !await stillOff(cancellationToken).ConfigureAwait(false) ||
            await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) != generation || LeaseLost(group))
        {
            return ClaimOutcome.Refused;
        }

        var expectedSrc = RecoveredIdle(olderSource ? null : left, token, certificate);
        var expectedDst = RecoveredIdle(right, token, certificate);
        if (!await IdleSurvivorAsync(src, srcField, left, expectedSrc, cancellationToken).ConfigureAwait(false) ||
            !await IdleSurvivorAsync(dstMirror, dstField, right, expectedDst, cancellationToken).ConfigureAwait(false) ||
            !await SettlementShownAsync(group, generation, expectedSrc, expectedDst, cancellationToken).ConfigureAwait(false))
        {
            return ClaimOutcome.Failed;
        }

        _opened.TryRemove((group, token), out _);
        return ClaimOutcome.Done;
    }

    public async Task<bool> ReadSettledAsync(string group, ClaimValue settled, CancellationToken cancellationToken)
    {
        return await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is { } generation &&
            await SettlementShownAsync(group, generation, settled, settled, cancellationToken).ConfigureAwait(false);
    }

    public async Task<ClaimOutcome> RecoverClosedAsync(string group, ClaimValue closed, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } generation ||
            await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return ClaimOutcome.Failed;
        }

        var field = AuthorityKind + group;
        var previous = pair.Src.Moves.GetValueOrDefault(field);
        if (previous is null || !InstanceClaimEvidence.IsOlderIdle(previous, closed.Token) || pair.Dst.Moves.GetValueOrDefault(MirrorKind + group) != closed ||
            InstanceClaimEvidence.Check(pair.Src, null, closed.Token, open: false) != ClaimOutcome.Done ||
            InstanceClaimEvidence.Check(pair.Dst, null, closed.Token, open: false) != ClaimOutcome.Done ||
            !await HoldsRestoreLeaseAsync(group, closed.Token, fence, allowUnfenced: false, cancellationToken).ConfigureAwait(false))
        {
            return ClaimOutcome.Refused;
        }

        try
        {
            return Map(await src.RememberClosedAsync(field, closed, previous).ConfigureAwait(false)) == ClaimOutcome.Done &&
                await SettlementShownAsync(group, generation, closed, closed, cancellationToken).ConfigureAwait(false)
                ? ClaimOutcome.Done : ClaimOutcome.Failed;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return ClaimOutcome.Failed;
        }
    }

    public async Task<bool> ReconcileAbandonAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } generation ||
            await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return false;
        }

        var authority = AuthorityKind + group;
        if (pair.Src.Malformed || InstanceClaimEvidence.Check(pair.Src, authority, token, open: false) == ClaimOutcome.Refused ||
            pair.Dst.Moves.GetValueOrDefault(MirrorKind + group) is not { Descriptor: Descriptor, Cert.Length: 0 } ||
            InstanceClaimEvidence.Check(pair.Dst, MirrorKind + group, token, open: true) != ClaimOutcome.Done ||
            !await HoldsRestoreLeaseAsync(group, token, fence, allowUnfenced: false, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        try
        {
            return Map(await src.RestoreOpenAsync(authority, token, Descriptor, pair.Src, confirm: false).ConfigureAwait(false)) == ClaimOutcome.Done &&
                await CheckPairAsync(group, token, generation, open: true, cancellationToken).ConfigureAwait(false) == ClaimOutcome.Done;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    // Each drop compares the field with this token's exact pend, so a claim written since stays; the Src goes first, as in every mirror cleanup.
    public async Task<bool> ReleasePendAsync(string group, string token, CancellationToken cancellationToken)
    {
        if (!holdsLease(group))
        {
            return false;
        }

        var pend = new ClaimValue(ClaimGrammar.Pending, token, Descriptor, string.Empty).Text;
        try
        {
            return await DropPendAsync(src, AuthorityKind + group, pend).ConfigureAwait(false) && await DropPendAsync(dstMirror, MirrorKind + group, pend).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    public async Task<ClaimStatus> StatusAsync(string group, string token, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } generation ||
            await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair || pair.Src.Malformed || pair.Dst.Malformed)
        {
            return ClaimStatus.Unknown;
        }

        var source = pair.Src.Moves.GetValueOrDefault(AuthorityKind + group);
        var mirror = pair.Dst.Moves.GetValueOrDefault(MirrorKind + group);
        if (OtherLive(source, token) || OtherLive(mirror, token))
        {
            return ClaimStatus.Unknown;
        }

        var srcOpen = source is { Status: ClaimGrammar.Open } && source.Token == token;
        var dstOpen = mirror is { Status: ClaimGrammar.Open } && mirror.Token == token;
        if (srcOpen != dstOpen)
        {
            alert?.Invoke(group, "claim_status_mixed", "both instances must show OPEN to abandon with a release certificate");
            return ClaimStatus.Mixed;
        }

        if (srcOpen)
        {
            return ClaimStatus.Open;
        }

        var pending = (source is { Status: ClaimGrammar.Pending } && source.Token == token) ||
            (mirror is { Status: ClaimGrammar.Pending } && mirror.Token == token);
        return pending ? ClaimStatus.Pending : ClaimStatus.Absent;
    }

    private static bool OtherLive(ClaimValue? value, string token) => value is { IsLive: true } && value.Token != token;

    private static bool CanRecoverOff(ClaimValue? value, string token, string certificate) =>
        value is null || (value.Token == token && value.Descriptor == Descriptor && value.Status switch
        {
            ClaimGrammar.Pending => value.Cert.Length == 0,
            ClaimGrammar.Idle => value.Cert.Length == 0 || value.Cert == certificate,
            ClaimGrammar.Open => certificate.Length > 0 && (value.Cert.Length == 0 || value.Cert == certificate),
            _ => false,
        });

    private static ClaimValue RecoveredIdle(ClaimValue? value, string token, string certificate) =>
        new(ClaimGrammar.Idle, token, Descriptor, value is { Status: ClaimGrammar.Pending or ClaimGrammar.Idle } ? value.Cert : certificate);

    private static ClaimValue? ExpectedSettlement(ClaimRecord record, string field, string token, string target)
    {
        if (!record.Moves.TryGetValue(field, out var value) || value.Token != token)
        {
            return null;
        }

        var canSettle = target == ClaimGrammar.Closed
            ? value.Status is ClaimGrammar.Open or ClaimGrammar.Closed && value.Cert.EndsWith(":" + KeyMoveStates.Done, StringComparison.Ordinal)
            : value.Status is ClaimGrammar.Pending or ClaimGrammar.Idle || (value.Status == ClaimGrammar.Open && value.Cert.EndsWith(":" + KeyMoveStates.Off, StringComparison.Ordinal));
        return canSettle ? value with { Status = target } : null;
    }

    private static Task<ClaimResult> SettleFieldAsync(ClaimStore store, string field, string token, string target) =>
        target == ClaimGrammar.Closed ? store.CloseAsync(field, token, confirm: false) : store.IdleAsync(field, token, confirm: false);

    private static async Task<bool> IdleSurvivorAsync(ClaimStore store, string field, ClaimValue? value, ClaimValue idle, CancellationToken cancellationToken)
    {
        if (value == idle)
        {
            return true;
        }

        try
        {
            if (value is { Status: ClaimGrammar.Open, Cert.Length: 0 })
            {
                var epoch = idle.Cert[..idle.Cert.IndexOf(':', StringComparison.Ordinal)];
                var certified = await store.ReleaseAsync(field, idle.Token, "cert", epoch, KeyMoveStates.Off, confirm: false, expected: value.Text).ConfigureAwait(false);
                if (Map(certified) != ClaimOutcome.Done)
                {
                    return false;
                }

                value = value with { Cert = idle.Cert };
            }

            // A lost copy still needs a spent token to refuse a delayed PEND.
            var write = value is null || value.Token != idle.Token ? store.RememberIdleAsync(field, idle, value, fencePend: true) : store.IdleIfAsync(field, value);
            return Map(await write.WaitAsync(cancellationToken).ConfigureAwait(false)) == ClaimOutcome.Done;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    private static async Task<bool> DropPendAsync(ClaimStore store, string field, string pend) =>
        await store.DropAsync(field, pend, MoveScripts.NewNonce()).ConfigureAwait(false) is ClaimCodes.Done or ClaimCodes.AlreadyDone or ClaimCodes.Refused;

    private async Task<ClaimOutcome> OpenMirrorAsync(string group, string token, GenerationPair generation, bool restore, bool repair, CancellationToken cancellationToken)
    {
        try
        {
            var mirror = restore ? ClaimOutcome.Refused : Map(await dstMirror.OpenAsync(MirrorKind + group, token, Descriptor, restore: false, confirm: false).ConfigureAwait(false));
            if (mirror == ClaimOutcome.Refused)
            {
                mirror = await RestoreMirrorAsync(group, token, generation, cancellationToken).ConfigureAwait(false);
            }

            if (mirror == ClaimOutcome.Refused)
            {
                alert?.Invoke(group, ClaimConflict, "the Dst claim record refused the mirror open");
                return ClaimOutcome.DoneUnconfirmed;
            }

            if (mirror != ClaimOutcome.Done || await CheckPairAsync(group, token, generation, open: true, cancellationToken).ConfigureAwait(false) != ClaimOutcome.Done)
            {
                return OpenUnavailable(group, repair, "both claims could not be verified after OPEN");
            }

            _opened[(group, token)] = generation;
            return ClaimOutcome.Done;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return OpenUnavailable(group, repair, "the OPEN step or its read-back failed");
        }
    }

    private async Task<ClaimOutcome> RestoreMirrorAsync(string group, string token, GenerationPair generation, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadAsync(generation, cancellationToken, dstFirst: true).ConfigureAwait(false) is not { } pair || LeaseLost(group))
        {
            return ClaimOutcome.Failed;
        }

        if (pair.Dst.Malformed || InstanceClaimEvidence.Check(pair.Src, AuthorityKind + group, token, open: true) != ClaimOutcome.Done)
        {
            return ClaimOutcome.Refused;
        }

        return Map(await dstMirror.RestoreOpenAsync(MirrorKind + group, token, Descriptor, pair.Dst, confirm: false).ConfigureAwait(false));
    }

    private async Task<ClaimOutcome> OpenSourceAsync(string group, string token, bool restore, LeaseFence? fence, GenerationPair generation, CancellationToken cancellationToken)
    {
        var field = AuthorityKind + group;
        try
        {
            if (!restore)
            {
                var ordinary = Map(await src.OpenAsync(field, token, Descriptor, restore: false, confirm: false).ConfigureAwait(false));
                if (ordinary != ClaimOutcome.Refused)
                {
                    return ordinary;
                }
            }

            if (await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair ||
                !await CanRestoreSourceAsync(group, token, pair, fence, requirePeer: !restore, open: restore, cancellationToken).ConfigureAwait(false))
            {
                return restore ? ClaimOutcome.Failed : ClaimOutcome.Refused;
            }

            return Map(await src.RestoreOpenAsync(field, token, Descriptor, pair.Src, confirm: false).ConfigureAwait(false));
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return ClaimOutcome.Failed;
        }
    }

    private async Task<bool> CanRestoreSourceAsync(string group, string token, (ClaimRecord Src, ClaimRecord Dst) pair, LeaseFence? fence, bool requirePeer, bool open, CancellationToken cancellationToken)
    {
        var field = AuthorityKind + group;
        if (InstanceClaimEvidence.Check(pair.Src, field, token, open: false) == ClaimOutcome.Refused || pair.Src.Malformed)
        {
            return false;
        }

        var replacesOlder = InstanceClaimEvidence.IsOlderIdle(pair.Src.Moves.GetValueOrDefault(field), token);
        if (!requirePeer && !replacesOlder)
        {
            return !LeaseLost(group);
        }

        return InstanceClaimEvidence.Check(pair.Dst, MirrorKind + group, token, open) == ClaimOutcome.Done &&
            await HoldsRestoreLeaseAsync(group, token, fence, allowUnfenced: !replacesOlder, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> HoldsRestoreLeaseAsync(string group, string token, LeaseFence? fence, bool allowUnfenced, CancellationToken cancellationToken)
    {
        try
        {
            var held = tokens is null || (fence is null ? allowUnfenced :
                await tokens.HoldsAsync(group, token, fence, cancellationToken).ConfigureAwait(false) is AcquisitionHold.None or AcquisitionHold.Owned);
            return held && !LeaseLost(group);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    private async Task<ClaimOutcome> SettleAsync(string group, string token, string target, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } generation ||
            await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair || pair.Src.Malformed || pair.Dst.Malformed)
        {
            return ClaimOutcome.Failed;
        }

        var authority = AuthorityKind + group;
        var mirror = MirrorKind + group;
        var expected = ExpectedSettlement(pair.Src, authority, token, target);
        if (expected is null || ExpectedSettlement(pair.Dst, mirror, token, target) != expected)
        {
            return ClaimOutcome.Refused;
        }

        var outcome = await StepAsync(group, () => SettleFieldAsync(src, authority, token, target), () => SettleFieldAsync(dstMirror, mirror, token, target), cancellationToken).ConfigureAwait(false);
        if (outcome != ClaimOutcome.Done)
        {
            return outcome;
        }

        if (!await SettlementShownAsync(group, generation, expected, expected, cancellationToken).ConfigureAwait(false))
        {
            return ClaimOutcome.Failed;
        }

        _opened.TryRemove((group, token), out _);
        return ClaimOutcome.Done;
    }

    private async Task<bool> SettlementShownAsync(string group, GenerationPair generation, ClaimValue? expectedSrc, ClaimValue? expectedDst, CancellationToken cancellationToken)
    {
        return await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is { } settled &&
            !settled.Src.Malformed && !settled.Dst.Malformed &&
            settled.Src.Moves.GetValueOrDefault(AuthorityKind + group) == expectedSrc &&
            settled.Dst.Moves.GetValueOrDefault(MirrorKind + group) == expectedDst;
    }

    private async Task<(ClaimOutcome Outcome, bool Repeated)> MirrorPendAsync(string group, string token, string revision, bool earlierSend, LeaseFence? fence, CancellationToken cancellationToken)
    {
        try
        {
            var mirror = await dstMirror.PendMirrorAsync(MirrorKind + group, token, Descriptor, revision).ConfigureAwait(false);
            switch (Map(mirror))
            {
                case ClaimOutcome.Refused:
                    alert?.Invoke(group, ClaimConflict, $"the Dst claim record refused the mirror pend ({mirror.Code})");
                    if (mirror.Code == ClaimCodes.TokenSpent && await FenceSpentAcquisitionAsync(group, token, earlierSend, fence, cancellationToken).ConfigureAwait(false))
                    {
                        await ClearAcquisitionAsync(group, token, uncertaintyOnly: false, fence, cancellationToken).ConfigureAwait(false);
                    }

                    return (ClaimOutcome.Refused, false);
                case ClaimOutcome.Done:
                    return (ClaimOutcome.Done, mirror.Code == ClaimCodes.AlreadyDone);
                default:
                    return (ClaimOutcome.Failed, false);
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            return (PendUnavailable(group, $"the Dst mirror pend could not be written: {ex.GetType().Name}"), false);
        }
    }

    private async Task<ClaimOutcome> ReconcilePendAsync(string group, string token, LeaseFence? fence, ClaimOutcome outcome, bool possiblyInFlight, CancellationToken cancellationToken)
    {
        // Every cleanup of the mirror reconciles with the Src first: a live pend of this token keeps it (and counts as pended), an unreadable Src keeps it, none found may release it.
        switch (await SrcHoldsPendAsync(group, token, cancellationToken).ConfigureAwait(false))
        {
            case true:
                return ClaimOutcome.Done;
            case null:
                alert?.Invoke(group, ClaimPendUncertain, "the Src pend cannot be read back; the Dst mirror pend was kept");
                return outcome;
        }

        // A surviving mirror may predate a rolled-back uncertainty mark. A read of Src cannot order that send.
        if (!await FenceSpentAcquisitionAsync(group, token, possiblyInFlight, fence, cancellationToken).ConfigureAwait(false))
        {
            alert?.Invoke(group, ClaimPendUncertain, "the Src pend could not be fenced; the Dst mirror pend was kept");
            return outcome;
        }

        var released = await ReleaseMirrorPendAsync(group, token, cancellationToken).ConfigureAwait(false);
        await ClearAcquisitionAsync(group, token, uncertaintyOnly: !released, fence, cancellationToken).ConfigureAwait(false);
        return outcome;
    }

    private async Task<bool> FenceSpentAcquisitionAsync(string group, string token, bool possiblyInFlight, LeaseFence? fence, CancellationToken cancellationToken)
    {
        var mayFence = !possiblyInFlight || time.GetElapsedTime(_uncertain.GetOrAdd((group, token), _ => time.GetTimestamp())) >= options.ClaimPendHold;
        return await OwnsAcquisitionAsync(group, token, fence, cancellationToken).ConfigureAwait(false) &&
            await FenceSourcePendAsync(group, token, mayFence, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> FenceSourcePendAsync(string group, string token, bool mayFence, CancellationToken cancellationToken)
    {
        try
        {
            var field = AuthorityKind + group;
            var value = ClaimGrammar.Parse(await src.ReadFieldAsync(field, cancellationToken).ConfigureAwait(false));
            var spent = value is { Status: ClaimGrammar.Idle } && value.Token == token;
            var idle = spent ? value! : new ClaimValue(ClaimGrammar.Idle, token, Descriptor, string.Empty);
            // Advance the revision atomically with the tombstone so any earlier send stays fenced after the row is replaced or pruned.
            return (spent || mayFence) && (value is null or { Status: ClaimGrammar.Idle }) &&
                Map(await src.RememberIdleAsync(field, idle, value, fencePend: true).ConfigureAwait(false)) == ClaimOutcome.Done;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    private ClaimOutcome PendUnavailable(string group, string detail)
    {
        alert?.Invoke(group, KeyMoveGateIds.PendWaitUnavailable, $"{detail}; the Src claim was not started");
        return ClaimOutcome.Failed;
    }

    private async Task<(ClaimOutcome Outcome, SrcPend Applied)> SrcPendAsync(string group, string token, string revision, CancellationToken cancellationToken)
    {
        try
        {
            return await src.PendAsync(AuthorityKind + group, token, Descriptor, string.Empty, revision).ConfigureAwait(false) switch
            {
                ClaimCodes.Done or ClaimCodes.AlreadyDone => (ClaimOutcome.Done, SrcPend.Applied),
                ClaimCodes.Refused or ClaimCodes.OtherGroup or ClaimCodes.OtherMove or ClaimCodes.TokenSpent or ClaimCodes.PendRevisionChanged => (ClaimOutcome.Refused, SrcPend.NotApplied),
                ClaimCodes.BadArgument or ClaimCodes.OwnMalformed or ClaimCodes.PointerChanged => (ClaimOutcome.Failed, SrcPend.NotApplied),
                _ => (ClaimOutcome.Failed, SrcPend.Uncertain),
            };
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            return (ClaimOutcome.Failed, ServerBarrier.NotSent(ex) ? SrcPend.NotApplied : SrcPend.Uncertain);
        }
    }

    private async Task<bool> OwnsAcquisitionAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) =>
        holdsLease(group) && (tokens is null || await tokens.HoldsAsync(group, token, fence, cancellationToken).ConfigureAwait(false) == AcquisitionHold.Owned);

    private async Task<(bool Owns, bool EarlierSend, string SrcRevision, string DstRevision)> CheckAcquisitionAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken)
    {
        try
        {
            var sourceRevision = await src.ReadPendRevisionAsync(cancellationToken).ConfigureAwait(false);
            var mirrorRevision = await dstMirror.ReadPendRevisionAsync(cancellationToken).ConfigureAwait(false);
            if (tokens is null)
            {
                return (true, false, sourceRevision, mirrorRevision);
            }

            if (await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } held)
            {
                return (false, true, sourceRevision, mirrorRevision);
            }

            var owns = held.Token == token && await OwnsAcquisitionAsync(group, token, fence, cancellationToken).ConfigureAwait(false);
            return (owns, held.SrcUncertain, sourceRevision, mirrorRevision);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (false, true, string.Empty, string.Empty);
        }
    }

    private async Task ClearAcquisitionAsync(string group, string token, bool uncertaintyOnly, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (!uncertaintyOnly)
        {
            _opened.TryRemove((group, token), out _);
            _uncertain.TryRemove((group, token), out _);
        }

        if (tokens is not null)
        {
            await tokens.ClearOwnedAsync(group, token, uncertaintyOnly, fence, cancellationToken).ConfigureAwait(false);
        }
    }

    // Whether the Src shows a live pend or open of this token; null when it cannot be read.
    private async Task<bool?> SrcHoldsPendAsync(string group, string token, CancellationToken cancellationToken)
    {
        try
        {
            var record = await src.ReadAsync().ConfigureAwait(false);
            if (record.Malformed)
            {
                return null;
            }

            return record.Moves.TryGetValue(AuthorityKind + group, out var value) && value.Token == token && value.IsLive;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    // A lost reply can be reconciled by reading back the mirror on the primary.
    private async Task<bool> ReleaseMirrorPendAsync(string group, string token, CancellationToken cancellationToken)
    {
        try
        {
            if (Map(await dstMirror.IdleIfAsync(MirrorKind + group, new ClaimValue(ClaimGrammar.Pending, token, Descriptor, string.Empty)).ConfigureAwait(false)) == ClaimOutcome.Done)
            {
                return true;
            }
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            // The reply may be lost after the release applied: the read below says which.
        }

        try
        {
            var record = await dstMirror.ReadAsync().ConfigureAwait(false);
            return !record.Malformed && !(record.Moves.TryGetValue(MirrorKind + group, out var value) && value.Token == token && value.IsLive);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    private async Task<ClaimOutcome> CheckPairAsync(string group, string token, GenerationPair generation, bool open, CancellationToken cancellationToken)
    {
        if (await _evidence.ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return ClaimOutcome.Failed;
        }

        var source = InstanceClaimEvidence.Check(pair.Src, AuthorityKind + group, token, open);
        return source == ClaimOutcome.Done ? InstanceClaimEvidence.Check(pair.Dst, MirrorKind + group, token, open) : source;
    }

    private ClaimOutcome OpenUnavailable(string group, bool repair, string detail)
    {
        alert?.Invoke(group, repair ? KeyMoveGateIds.MirrorRepairPending : KeyMoveGateIds.MirrorOpenUnavailable, detail);
        return ClaimOutcome.DoneUnconfirmed;
    }

    private bool LeaseLost(string group)
    {
        if (holdsLease(group))
        {
            return false;
        }

        alert?.Invoke(group, "lease_lost", "the claim step was not sent");
        return true;
    }

    private async Task<ClaimOutcome> StepAsync(string group, Func<Task<ClaimResult>> authority, Func<Task<ClaimResult>> mirror, CancellationToken cancellationToken)
    {
        if (LeaseLost(group))
        {
            return ClaimOutcome.Failed;
        }

        ClaimOutcome outcome;
        try
        {
            outcome = Map(await authority().ConfigureAwait(false));
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return ClaimOutcome.Failed;
        }

        return outcome == ClaimOutcome.Done ? await MirrorAsync(group, mirror, cancellationToken).ConfigureAwait(false) : outcome;
    }

    private async Task<ClaimOutcome> MirrorAsync(string group, Func<Task<ClaimResult>> mirror, CancellationToken cancellationToken)
    {
        try
        {
            var result = await mirror().ConfigureAwait(false);
            if (result.Code is ClaimCodes.OtherGroup or ClaimCodes.OtherMove)
            {
                alert?.Invoke(group, ClaimConflict, $"the Dst claim record refused the mirror ({result.Code})");
            }
            return Map(result);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return ClaimOutcome.Failed;
        }
    }
}
