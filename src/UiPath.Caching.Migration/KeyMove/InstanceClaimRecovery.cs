using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

// The Src field supplies mirror repair. A pending claim still owned by the acquisition token is left for that acquisition.
internal sealed class InstanceClaimRecovery(
    IInstanceClaimSteps claim,
    InstanceMirrorRepair mirror,
    InstanceClaimReader reader,
    ClaimReleaseEvidence releaseEvidence,
    KeyMoveStateOptions options,
    TimeProvider time,
    Action<string, string, string>? alert = null,
    IAdmissionBaselines? baselines = null,
    string app = "",
    IAcquisitionTokens? tokens = null,
    IGenerationSource? generations = null,
    IAcquisitionTokens? guard = null,
    Func<string, LeaseFence?>? fence = null)
{
    private const string ClaimOrphan = "claim_orphan";
    private const string ClaimUnreadable = "claim_unreadable";
    private const string ReleaseUnproven = "claim_release_unproven";
    private readonly ConcurrentDictionary<(string Group, string Token), long> _pendSeen = new();

    private enum ReleaseProof
    {
        Proven,
        Pending,
        Unbound,
        Unreadable,
    }

    public async Task RefreshAsync(string group, StateRecord? state, CancellationToken cancellationToken, Func<StateRecord, CancellationToken, Task<bool>>? repairOffControls = null)
    {
        InstanceClaims claims;
        try
        {
            claims = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            alert?.Invoke(group, ClaimUnreadable, ex.GetType().Name);
            return;
        }

        if (claims.SrcMalformed)
        {
            alert?.Invoke(group, "claim_malformed", "the Src claim record holds a field outside the grammar");
            return;
        }

        if (!claims.MirrorKnown)
        {
            alert?.Invoke(group, ClaimUnreadable, "the destination claim could not be read");
            return;
        }

        if (await RecoverOffAsync(group, state, claims, repairOffControls, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var restoreSource = NeedsSourceRestore(state, claims.Src);
        if (restoreSource)
        {
            await RecreateAsync(group, state, claims, cancellationToken).ConfigureAwait(false);
        }

        if (claims.Src is null)
        {
            await ReleaseOrphanMirrorPendAsync(group, state, claims, cancellationToken).ConfigureAwait(false);
        }
        else if (!restoreSource)
        {
            await SettleAsync(group, claims.Src, state, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await RepairMirrorAsync(group, await reader.ReadAsync(group, cancellationToken, mirrorFirst: true).ConfigureAwait(false), state, repairOffControls, cancellationToken).ConfigureAwait(false);
            await ReconcileOrphanBaselinesAsync(group, state, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            alert?.Invoke(group, ClaimUnreadable, ex.GetType().Name);
        }
    }

    private static bool Swept(StateRecord state) => state is { Durable: true, State: KeyMoveStates.Done, Id.Length: > 0 } && state.Swept == state.Id;

    private static bool NeedsSourceRestore(StateRecord? state, ClaimValue? source) =>
        source is null || state is { Durable: true, Claim.Length: > 0, State: not KeyMoveStates.Off } && InstanceClaimEvidence.IsOlderIdle(source, state.Claim);

    private static bool ReleasedOff(StateRecord state, string token, long epoch, string cert) =>
        state is { Durable: true, State: KeyMoveStates.Off } && state.Claim == token && state.Ep == epoch && state.Release == $"{token}:{cert}";

    // The state that certified the claim was lost, and the one rebuilt in its place has a later epoch and ends the claim under it.
    private static bool RebuiltOff(StateRecord state, string token, long certified) =>
        state.Field(StateFields.RebuildIdentity) == state.Id && state.Ep > certified && ReleasedOff(state, token, state.Ep, $"{state.Ep}:{KeyMoveStates.Off}");

    private static bool IsPendingFor(ClaimValue? value, string token) =>
        value is { Status: ClaimGrammar.Pending } && value.Token == token;

    private static (long Ep, bool Swept) ParseCert(string cert)
    {
        var colon = cert.IndexOf(':', StringComparison.Ordinal);
        return (long.Parse(cert[..colon], NumberStyles.None, CultureInfo.InvariantCulture), cert[(colon + 1)..] == KeyMoveStates.Done);
    }

    private static bool IsCertifiedOffSurvivor(ClaimValue? value, string token, string certificate) =>
        value is { Status: ClaimGrammar.Open or ClaimGrammar.Idle } && value.Token == token && value.Cert == certificate;

    // A settled pair can have a certificate only on the side that had opened. Retry baseline removal after verifying it again.
    private static bool IsMixedIdle(InstanceClaims claims, string token, string certificate)
    {
        var plain = new ClaimValue(ClaimGrammar.Idle, token, InstanceMoveClaim.Descriptor, string.Empty);
        var certified = plain with { Cert = certificate };
        return (claims.Src == plain && claims.Mirror == certified) || (claims.Src == certified && claims.Mirror == plain);
    }

    private static bool IsHalfReleased(InstanceClaims claims, string token, string certificate)
    {
        var idle = new ClaimValue(ClaimGrammar.Idle, token, InstanceMoveClaim.Descriptor, certificate);
        return claims.Src == idle && claims.Mirror == (idle with { Status = ClaimGrammar.Open });
    }

    // A closed Src field with a certificate, no mirror and no claim in the state is a finished move whose mirror an operator dropped after its state was lost.
    private static bool SettledHistory(ClaimValue src, bool mirrorAbsent, StateRecord? state) =>
        mirrorAbsent && string.IsNullOrEmpty(state?.Claim) && src.Status == ClaimGrammar.Closed && src.Cert.Length > 0;

    private async Task<bool> RecoverOffAsync(string group, StateRecord? state, InstanceClaims claims, Func<StateRecord, CancellationToken, Task<bool>>? repairOffControls, CancellationToken cancellationToken)
    {
        if (state is not { Durable: true, State: KeyMoveStates.Off, Claim.Length: > 0 } off || claims.MirrorMalformed)
        {
            return false;
        }

        var token = off.Claim;
        var certificate = $"{off.Ep}:{KeyMoveStates.Off}";
        var rolledBackSource = InstanceClaimEvidence.IsOlderIdle(claims.Src, token) && IsCertifiedOffSurvivor(claims.Mirror, token, certificate);
        var survivor = claims.Src is null || claims.Mirror is null ? claims.Src ?? claims.Mirror : null;
        var pending = IsPendingFor(claims.Src, token) || IsPendingFor(claims.Mirror, token);
        var publishedCertificate = ReleasedOff(off, token, off.Ep, certificate) &&
            (rolledBackSource || pending || IsCertifiedOffSurvivor(survivor, token, certificate) ||
                IsMixedIdle(claims, token, certificate) || IsHalfReleased(claims, token, certificate));
        if (!publishedCertificate && !pending && survivor is not { Status: ClaimGrammar.Idle, Cert.Length: 0 })
        {
            return false;
        }

        var result = await claim.RecoverIdleAsync(group, token, publishedCertificate ? certificate : string.Empty, StillOffAsync, cancellationToken).ConfigureAwait(false);
        if (result != ClaimOutcome.Done)
        {
            alert?.Invoke(group, ClaimOrphan, "the published Off state and both claim records could not be reconciled");
        }

        return true;

        Task<bool> StillOffAsync(CancellationToken ct) => ProveOffAsync(group, off, publishedCertificate ? repairOffControls : null, ct);
    }

    private async Task<bool> ProveOffAsync(string group, StateRecord off, Func<StateRecord, CancellationToken, Task<bool>>? repair, CancellationToken cancellationToken)
    {
        if (await AcquisitionOwnsAsync(group, off.Claim, cancellationToken).ConfigureAwait(false) != false)
        {
            return false;
        }

        return await releaseEvidence.IsPublishedOffAsync(group, off, cancellationToken).ConfigureAwait(false) ||
            repair is not null && await repair(off, cancellationToken).ConfigureAwait(false) &&
            await releaseEvidence.IsPublishedOffAsync(group, off, cancellationToken).ConfigureAwait(false);
    }

    // Restore the durable state's claim over an absent row or an older IDLE.
    private async Task RecreateAsync(string group, StateRecord? state, InstanceClaims claims, CancellationToken cancellationToken)
    {
        if (state is null)
        {
            if (claims.Mirror is { IsLive: true })
            {
                alert?.Invoke(group, ClaimOrphan, "the mirror is live and neither the Src field nor the state exists");
            }

            return;
        }

        if (state.Claim.Length == 0 || !state.Durable || state.State == KeyMoveStates.Off)
        {
            return;
        }

        var token = state.Claim;
        if (Swept(state) && InstanceClaimEvidence.IsOlderIdle(claims.Src, token) &&
            claims.Mirror is { } closed && closed == new ClaimValue(ClaimGrammar.Closed, token, InstanceMoveClaim.Descriptor, $"{state.Ep}:{KeyMoveStates.Done}"))
        {
            if (await claim.RecoverClosedAsync(group, closed, fence?.Invoke(group), cancellationToken).ConfigureAwait(false) != ClaimOutcome.Done)
            {
                RestoreFailed(group);
            }

            return;
        }

        if (await claim.OpenAsync(group, token, restore: true, fence?.Invoke(group), cancellationToken).ConfigureAwait(false) is not ClaimOutcome.Done)
        {
            RestoreFailed(group);
            return;
        }

        if (Swept(state))
        {
            await CertifyFromStateAsync(group, token, state, cancellationToken).ConfigureAwait(false);
        }
    }

    private void RestoreFailed(string group) => alert?.Invoke(group, "claim_restore_failed", "restoring the claim from ct did not complete");

    private async Task SettleAsync(string group, ClaimValue field, StateRecord? state, CancellationToken cancellationToken)
    {
        switch (field.Status)
        {
            case ClaimGrammar.Pending:
                await SettlePendAsync(group, field, state, cancellationToken).ConfigureAwait(false);
                break;
            case ClaimGrammar.Open when field.Cert.Length == 0:
                await SettleOpenAsync(group, field, state, cancellationToken).ConfigureAwait(false);
                break;
            case ClaimGrammar.Open:
                await ReleaseCertifiedAsync(group, field, state, cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    private async Task SettlePendAsync(string group, ClaimValue field, StateRecord? state, CancellationToken cancellationToken)
    {
        if (state?.Claim == field.Token)
        {
            _pendSeen.TryRemove((group, field.Token), out _);
            if (state is { Durable: true, State: not KeyMoveStates.Off } && await claim.OpenAsync(group, field.Token, restore: false, null, cancellationToken).ConfigureAwait(false) == ClaimOutcome.Done && Swept(state))
            {
                await CertifyFromStateAsync(group, field.Token, state, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        if (await AcquisitionOwnsAsync(group, field.Token, cancellationToken).ConfigureAwait(false) != false)
        {
            _pendSeen.TryRemove((group, field.Token), out _);
            return;
        }

        if (HoldElapsed(group, field.Token))
        {
            await SettleOrphanPendAsync(group, field.Token, cancellationToken).ConfigureAwait(false);
        }
    }

    // Whether the stored acquisition holds this token: null when it cannot be read, which leaves everything as it is. Without a token seam nothing is owned.
    private async Task<bool?> AcquisitionOwnsAsync(string group, string token, CancellationToken cancellationToken)
    {
        if (tokens is null)
        {
            return false;
        }

        try
        {
            return await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } held && held.Token == token;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    // The Src field is absent (this refresh just read it): a mirror PEND with no acquisition behind it, or whose Src pend is marked uncertain and is now shown absent, is orphaned.
    private async Task ReleaseOrphanMirrorPendAsync(string group, StateRecord? state, InstanceClaims claims, CancellationToken cancellationToken)
    {
        if (claims.Mirror is not { Status: ClaimGrammar.Pending } pend || !claims.MirrorKnown || claims.MirrorMalformed || state?.Claim == pend.Token)
        {
            return;
        }

        AcquisitionToken? held = null;
        if (tokens is not null)
        {
            try
            {
                held = await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                return;
            }
        }

        // A matching pt blocks the release whatever ptu says: the acquisition still owns this mirror, and a driver that is paused or retrying, or a Src PEND whose reply was lost, can still produce a live Src
        // pend that needs it. Only the acquisition itself, or an abandon, settles its own mirror; the hold cancels nothing.
        if (held?.Token == pend.Token)
        {
            return;
        }

        if (!HoldElapsed(group, pend.Token))
        {
            return;
        }

        await SettleOrphanPendAsync(group, pend.Token, cancellationToken).ConfigureAwait(false);
    }

    private async Task SettleOrphanPendAsync(string group, string token, CancellationToken cancellationToken)
    {
        var result = await claim.RecoverIdleAsync(group, token, string.Empty, StillOrphanAsync, cancellationToken).ConfigureAwait(false);
        if (result == ClaimOutcome.Done)
        {
            _pendSeen.TryRemove((group, token), out _);
            return;
        }

        alert?.Invoke(group, ClaimOrphan, "the pending claim could not be released on both primaries");

        async Task<bool> StillOrphanAsync(CancellationToken ct) =>
            await AcquisitionOwnsAsync(group, token, ct).ConfigureAwait(false) == false &&
            await releaseEvidence.IsOrphanAsync(group, token, ct).ConfigureAwait(false);
    }

    private bool HoldElapsed(string group, string token)
    {
        var now = time.GetTimestamp();
        return time.GetElapsedTime(_pendSeen.GetOrAdd((group, token), now), now) >= options.ClaimPendHold;
    }

    private async Task SettleOpenAsync(string group, ClaimValue field, StateRecord? state, CancellationToken cancellationToken)
    {
        if (state is null)
        {
            alert?.Invoke(group, ClaimOrphan, "the claim is open with no certificate and the state is gone; the operator releases it");
            return;
        }

        if (state.Claim != field.Token)
        {
            alert?.Invoke(group, "claim_conflict", "the state names another claim token than the open field");
            return;
        }

        if (Swept(state) || ReleasedOff(state, field.Token, state.Ep, $"{state.Ep}:{KeyMoveStates.Off}"))
        {
            await CertifyFromStateAsync(group, field.Token, state, cancellationToken).ConfigureAwait(false);
        }
    }

    // Use the published terminal identity as evidence before certifying and settling either claim.
    private async Task CertifyFromStateAsync(string group, string token, StateRecord state, CancellationToken cancellationToken)
    {
        var swept = state.State == KeyMoveStates.Done;
        if (await claim.CertifyAsync(group, token, state.Ep, swept ? KeyMoveStates.Done : KeyMoveStates.Off, null, cancellationToken).ConfigureAwait(false) != ClaimOutcome.Done)
        {
            return;
        }

        _ = swept
            ? await claim.CloseAsync(group, token, cancellationToken).ConfigureAwait(false)
            : await claim.ReleaseIdleAsync(group, token, null, cancellationToken).ConfigureAwait(false);
    }

    // The field's off certificate goes to idle; its done certificate goes to closed only while the state shows done.
    private async Task ReleaseCertifiedAsync(string group, ClaimValue field, StateRecord? state, CancellationToken cancellationToken)
    {
        var (certEp, swept) = ParseCert(field.Cert);
        if (!swept)
        {
            // A certificate can survive a failed DURABLE write. Release requires the matching published state.
            if (state is not null && (ReleasedOff(state, field.Token, certEp, field.Cert) || RebuiltOff(state, field.Token, certEp)))
            {
                await CertifyFromStateAsync(group, field.Token, state, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                alert?.Invoke(group, "claim_cert_unpublished", "the claim carries an off certificate and the state does not show that identity as DURABLE with the matching rel; it is not released");
            }
        }
        else if (state is not null && state.Ep == certEp && state.Claim == field.Token && Swept(state))
        {
            await CertifyFromStateAsync(group, field.Token, state, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            alert?.Invoke(group, ClaimOrphan, "the done certificate lacks matching durable done sweep evidence");
        }
    }

    // Only the baselines of the settled claim's own token go, and none while pt names a newer acquisition: that one owns its baselines and its mirror.
    private async Task ClearBaselinesAsync(string group, string token, CancellationToken cancellationToken)
    {
        if (baselines is null)
        {
            return;
        }

        try
        {
            if (tokens is not null && await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } held && held.Token != token)
            {
                return;
            }

            await baselines.ClearAsync(app, token, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            alert?.Invoke(group, KeyMoveGateIds.BaselineUnavailable, $"the baselines could not be removed: {ex.GetType().Name}");
        }
    }

    // Src to mirror only: the mirror is brought to the status and certificate of the Src field, and a mirror that is ahead is left alone.
    private async Task RepairMirrorAsync(string group, InstanceClaims claims, StateRecord? state, Func<StateRecord, CancellationToken, Task<bool>>? repairOffControls, CancellationToken cancellationToken)
    {
        if (claims.Src is not { } src || claims.SrcMalformed || !claims.MirrorKnown || src.Status == ClaimGrammar.Pending)
        {
            return;
        }

        if (claims.MirrorMalformed)
        {
            alert?.Invoke(group, "claim_malformed", "the Dst claim record holds a field outside the grammar");
            return;
        }

        var held = claims.Mirror is { } m && m.Token == src.Token ? m : null;
        if (claims.Mirror is { } other && other.Token != src.Token && other.IsLive)
        {
            alert?.Invoke(group, "claim_conflict", "the mirror holds another token than the Src field");
            return;
        }

        switch (src.Status)
        {
            case ClaimGrammar.Open:
                await RepairOpenAsync(group, src, held, cancellationToken).ConfigureAwait(false);
                break;
            case ClaimGrammar.Idle or ClaimGrammar.Closed:
                await RepairSettledAsync(group, src, held, claims.Mirror is null, claims.MirrorRecord!, (state, repairOffControls), cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    private async Task RepairOpenAsync(string group, ClaimValue src, ClaimValue? held, CancellationToken cancellationToken)
    {
        if (held is { IsLive: false })
        {
            alert?.Invoke(group, "claim_mirror_ahead", $"the mirror is {held.Status} while the Src field is open; it is not copied to the Src");
            return;
        }

        if (held is not { Status: ClaimGrammar.Open } || await BaselineBehindAsync(src.Token, cancellationToken).ConfigureAwait(false))
        {
            // Read back both OPENs in their current generations before advancing the admission baseline.
            await claim.OpenAsync(group, src.Token, restore: true, fence?.Invoke(group), cancellationToken).ConfigureAwait(false);
            return;
        }

        if (src.Cert.Length > 0 && held.Cert.Length == 0)
        {
            var (ep, swept) = ParseCert(src.Cert);
            await mirror.CertifyAsync(group, src.Token, ep, swept, cancellationToken).ConfigureAwait(false);
        }
    }

    // The baselines are read first, then the guard, then the claims: an acquisition writes pt before its baseline and its pend before it clears pt, so whatever the guard and the later read show of a token is
    // the truth about it by the time it is removed.
    private async Task ReconcileOrphanBaselinesAsync(string group, StateRecord? state, CancellationToken cancellationToken)
    {
        if (baselines is null || guard is null)
        {
            return;
        }

        try
        {
            var found = new[] { (await baselines.ReadDstAsync(app, cancellationToken).ConfigureAwait(false))?.Token, (await baselines.ReadSrcAsync(app, cancellationToken).ConfigureAwait(false))?.Token };
            foreach (var token in found.OfType<string>().Distinct())
            {
                if (state?.Claim == token)
                {
                    continue;
                }

                var hold = await guard.HoldsAsync(group, token, fence?.Invoke(group), cancellationToken).ConfigureAwait(false);
                if (hold is AcquisitionHold.LeaseNotHeld or AcquisitionHold.Other or AcquisitionHold.Owned)
                {
                    continue;
                }

                var fresh = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
                if (fresh.SrcMalformed || !fresh.MirrorKnown || fresh.MirrorMalformed || (fresh.Src is { IsLive: true } srcField && srcField.Token == token) || (fresh.Mirror is { IsLive: true } mirrorField && mirrorField.Token == token))
                {
                    continue;
                }

                await baselines.ClearAsync(app, token, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            alert?.Invoke(group, KeyMoveGateIds.BaselineUnavailable, $"the orphan baselines could not be reconciled: {ex.GetType().Name}");
        }
    }

    // Detect a promotion since the mirror was read back for this token.
    private async Task<bool> BaselineBehindAsync(string token, CancellationToken cancellationToken)
    {
        if (baselines is null || generations is null)
        {
            return false;
        }

        try
        {
            return await baselines.ReadDstAsync(app, cancellationToken).ConfigureAwait(false) is { } held
                && held.Token == token
                && await generations.ReadAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false) is { } current
                && current != held.Generation;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            return false;
        }
    }

    // A settled Src field: the mirror follows its certificate to idle or closed; a mirror that was never written needs nothing, but a lost closed one is recreated.
    private async Task RepairSettledAsync(string group, ClaimValue src, ClaimValue? held, bool mirrorAbsent, ClaimRecord observed, (StateRecord? State, Func<StateRecord, CancellationToken, Task<bool>>? RepairOffControls) evidence, CancellationToken cancellationToken)
    {
        var closed = src.Status == ClaimGrammar.Closed;
        if (!closed && held is null)
        {
            return; // A one-sided release clears its baseline only through published Off evidence.
        }

        // A source that failed over can show an older move than the state names, and its CLOSED must not replace that move's mirror.
        if (held is null && evidence.State?.Claim != src.Token)
        {
            if (!SettledHistory(src, mirrorAbsent, evidence.State))
            {
                alert?.Invoke(group, "claim_conflict", "the state does not name the move of the Src field");
            }

            return;
        }

        // The mirror may be the last live claim: the Src certificate alone does not retire it.
        if (held is { IsLive: true } && src.Cert.Length > 0 &&
            await ReleaseProvenAsync(group, src, closed, evidence.State, evidence.RepairOffControls, cancellationToken).ConfigureAwait(false) is var proof && proof != ReleaseProof.Proven)
        {
            alert?.Invoke(group, proof == ReleaseProof.Unreadable ? ClaimUnreadable : ReleaseUnproven, proof switch
            {
                ReleaseProof.Unreadable => "the release evidence could not be read",
                ReleaseProof.Pending => "the mirror is live and the release of the Src certificate is not proven yet; upkeep retries",
                _ => "the mirror is live and no durable state names the Src certificate; after a lost state record an operator confirms the move is off and drops the mirror",
            });
            return;
        }

        if ((held == src || await SettleMirrorAsync(group, src, held, closed, observed, cancellationToken).ConfigureAwait(false)) &&
            await claim.ReadSettledAsync(group, src, cancellationToken).ConfigureAwait(false))
        {
            await ClearBaselinesAsync(group, src.Token, cancellationToken).ConfigureAwait(false);

            // Every pass over a settled claim, so a removal that failed or that the end of the move never reached is done.
            await claim.RemoveReplicaModesAsync(group, cancellationToken).ConfigureAwait(false);
        }
    }

    // Unbound needs an operator; Pending is left for a later upkeep pass.
    private async Task<ReleaseProof> ReleaseProvenAsync(string group, ClaimValue src, bool closed, StateRecord? state, Func<StateRecord, CancellationToken, Task<bool>>? repair, CancellationToken cancellationToken)
    {
        var (ep, _) = ParseCert(src.Cert);
        if (state is null || state.Claim != src.Token || state.Ep != ep)
        {
            return ReleaseProof.Unbound;
        }

        if (closed || !ReleasedOff(state, src.Token, ep, src.Cert))
        {
            return closed && Swept(state) ? ReleaseProof.Proven : ReleaseProof.Pending;
        }

        var owned = await AcquisitionOwnsAsync(group, state.Claim, cancellationToken).ConfigureAwait(false);
        if (owned != false)
        {
            return owned is null ? ReleaseProof.Unreadable : ReleaseProof.Pending;
        }

        var published = await releaseEvidence.PublishedOffAsync(group, state, cancellationToken).ConfigureAwait(false);
        if (published == false && repair is not null && await repair(state, cancellationToken).ConfigureAwait(false))
        {
            published = await releaseEvidence.PublishedOffAsync(group, state, cancellationToken).ConfigureAwait(false);
        }

        return published switch
        {
            true => ReleaseProof.Proven,
            false => ReleaseProof.Pending,
            null => ReleaseProof.Unreadable,
        };
    }

    private async Task<bool> SettleMirrorAsync(string group, ClaimValue src, ClaimValue? held, bool closed, ClaimRecord observed, CancellationToken cancellationToken)
    {
        if (!closed && held is { Status: ClaimGrammar.Pending })
        {
            return await mirror.IdleAsync(group, src.Token, cancellationToken).ConfigureAwait(false) == ClaimOutcome.Done;
        }

        if (src.Cert.Length == 0 || held is { IsLive: false })
        {
            return false;
        }

        var (ep, swept) = ParseCert(src.Cert);
        if (held is not { Status: ClaimGrammar.Open }
            && await mirror.RestoreOpenAsync(group, src.Token, observed, cancellationToken).ConfigureAwait(false) is not ClaimOutcome.Done)
        {
            return false;
        }

        if (held?.Cert != src.Cert
            && await mirror.CertifyAsync(group, src.Token, ep, swept, cancellationToken).ConfigureAwait(false) != ClaimOutcome.Done)
        {
            return false;
        }

        var outcome = closed
            ? await mirror.CloseAsync(group, src.Token, cancellationToken).ConfigureAwait(false)
            : await mirror.IdleAsync(group, src.Token, cancellationToken).ConfigureAwait(false);
        return outcome == ClaimOutcome.Done;
    }
}
