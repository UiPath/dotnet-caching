using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StateRecovery
{
    internal const string RecordsDisagree = "records_disagree";
    internal const string RecordsUnreadable = "records_unreadable";
    internal const string RecordsBehind = "records_behind";
    internal const string TransitionPending = "transition_pending";
    internal const string ClaimMalformed = "claim_malformed";
    internal const string ClaimMissing = "claim_missing";
    internal const string PurgeUnknown = "purge_unknown";

    private const string CacheList = "cl";
    private const string PreviousState = "pst";

    // The texts that quarantine or release a witness repair never come from the caller of a rebuild.
    private const string RebuildConfirmation = "rebuild";

    /// <summary>Reads the group's router claim; null when the node keeps none.</summary>
    internal Func<string, CancellationToken, Task<ClaimValue?>>? ReadRouterClaim { get; init; }

    /// <summary>Rebuilds a state that is missing or older than the control records, from those records alone. The detail is the reason of a refusal, and the new identity of a rebuilt state.</summary>
    public async Task<(KeyMoveRebuildResult Result, string? Detail)> RebuildAsync(string group, StateRebuild rebuild, SequenceOptions sequenceOptions, CancellationToken cancellationToken)
    {
        RecoveryResult? result = null;
        try
        {
            result = await ReassertAsync(new ReassertRequest(group, RebuildConfirmation, Sequence: sequenceOptions, Rebuild: rebuild), cancellationToken).ConfigureAwait(false);
        }
        catch (FormatException) when (!rebuild.Sent)
        {
            return (KeyMoveRebuildResult.Refused, RecordsUnreadable);
        }
        catch (Exception ex) when (rebuild.Sent && ex is RedisException or TimeoutException)
        {
            // The stored state tells below whether the write applied.
        }

        return result switch
        {
            { Outcome: RecoveryOutcome.RebuildStored } => await ConfirmRebuildAsync(group, sequenceOptions, cancellationToken).ConfigureAwait(false),
            { Transition: null } => Unsent(result),
            { Transition.Outcome: TransitionOutcome.Completed } => (KeyMoveRebuildResult.Rebuilt, rebuild.Id),
            _ => await ReadBackAsync(group, rebuild, result?.Transition, cancellationToken).ConfigureAwait(false),
        };
    }

    private static (KeyMoveRebuildResult Result, string? Detail) Unsent(RecoveryResult result) => result.Outcome switch
    {
        RecoveryOutcome.NotNeeded => (KeyMoveRebuildResult.NotNeeded, null),
        RecoveryOutcome.NoRecords => (KeyMoveRebuildResult.NoRecords, null),
        RecoveryOutcome.RebuildPending => (KeyMoveRebuildResult.Unknown, null),
        _ => (KeyMoveRebuildResult.Refused, result.Detail ?? RecordsDisagree),
    };

    private static (RecoveryEvidence Evidence, RecoveryResult? Failure) SelectRebuildEvidence(
        StateRebuild rebuild, StateRecord? stored, IReadOnlyDictionary<string, string>[] found)
    {
        if (AnswerWithoutRebuild(rebuild, stored, found) is { } answer)
        {
            return (default, answer);
        }

        var (evidence, failure) = SelectInstanceReassertEvidence(null, null, stored, found);
        return (evidence, failure ?? EvidenceRefusal(rebuild, evidence, stored, found));
    }

    private static RecoveryResult? AnswerWithoutRebuild(StateRebuild rebuild, StateRecord? stored, IReadOnlyDictionary<string, string>[] found)
    {
        if (stored is null && found.Length == 0)
        {
            return new RecoveryResult(RecoveryOutcome.NoRecords);
        }

        if (stored is null || Array.Exists(found, record => EpochOf(record) > stored.Ep || (EpochOf(record) == stored.Ep && record.GetValueOrDefault(StateFields.Id) != stored.Id)))
        {
            return null;
        }

        if (rebuild.KnownEpoch > stored.Ep)
        {
            return Refused(RecordsBehind);
        }

        var same = Array.FindAll(found, record => EpochOf(record) == stored.Ep);
        if (Array.Exists(same, record => !NamesStageOf(record, stored)) || CachesDisagree(stored, stored.Ep, same))
        {
            return Refused(RecordsDisagree);
        }

        var rebuilt = stored.Field(StateFields.RebuildIdentity) == stored.Id;
        return (stored.Durable, rebuilt) switch
        {
            (true, true) => new RecoveryResult(RecoveryOutcome.RebuildStored),
            (true, false) => new RecoveryResult(RecoveryOutcome.NotNeeded),
            (false, true) => new RecoveryResult(RecoveryOutcome.RebuildPending),
            _ => Refused(TransitionPending),
        };
    }

    // What the records leave open is refused: a stage a node has passed, two answers for one identity, and a run whose caches or markers no record names.
    private static RecoveryResult? EvidenceRefusal(StateRebuild rebuild, in RecoveryEvidence evidence, StateRecord? stored, IReadOnlyDictionary<string, string>[] found)
    {
        // The epoch a node acts on was durable, so it is compared with the committed stage, and not with a transition the records only attempted.
        var committed = evidence.CommittedEp;
        if (rebuild.KnownEpoch > committed)
        {
            return Refused(RecordsBehind);
        }

        var same = found.Select(DurableControlEvidence).OfType<RecoveryEvidence>().Where(item => item.CommittedEp == committed).ToArray();
        if (CachesDisagree(stored, committed, found) || Differ(same.Select(item => item.Fg)) || Differ(same.Select(item => item.Rg)))
        {
            return Refused(RecordsDisagree);
        }

        var unnamedRun = evidence is { Direction: MoverPasses.Forward, State: KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done } && string.IsNullOrEmpty(evidence.Fg);
        return unnamedRun || (evidence.State != KeyMoveStates.Off && evidence.Encoded.Length == 0) ? Refused(RecordsUnreadable) : null;
    }

    // An off state takes the caches of its registration in place, under the identity its records were written with, so it can name others than they do.
    private static bool CachesDisagree(StateRecord? stored, long committed, IReadOnlyDictionary<string, string>[] found)
    {
        var held = stored is { Durable: true, State: not KeyMoveStates.Off } && stored.Ep == committed ? stored.Caches : null;
        var named = found.Select(DurableControlEvidence).OfType<RecoveryEvidence>().Where(item => item.CommittedEp == committed).Select(item => item.Encoded);
        return Array.Exists(found, record => record.TryGetValue(CacheList, out var listed) && listed != GatesOf(record)) || Differ(named.Append(held));
    }

    private static bool Differ(IEnumerable<string?> values) => values.Where(value => !string.IsNullOrEmpty(value)).Distinct().Skip(1).Any();

    private static bool NamesStageOf(IReadOnlyDictionary<string, string> record, StateRecord stored) =>
        (record.GetValueOrDefault(StateFields.State), record.GetValueOrDefault(StateFields.Direction), ParseNPop(record, StateFields.RecordNPop)) == (stored.State, stored.Direction, stored.NPop);

    // A record that lost its epoch or its commit flag cannot be told from one that was never committed. Every write of a record names its stage and the one before it, also at the first start, so one that does not was changed since.
    private static bool IsReadable(IReadOnlyDictionary<string, string> record) =>
        HasControlEpoch(record) &&
        record.GetValueOrDefault(StateFields.Durable) is "0" or "1" &&
        NamesStage(record, StateFields.State, StateFields.Direction, StateFields.RecordNPop) &&
        (record[StateFields.Durable] == "1" || NamesStage(record, PreviousState, "pdir", "pnp")) &&
        GatedCachesOf(record).All(name => MoveKeyNames.IsValidName(name)) &&
        DurableControlEvidence(record) is not null;

    private static bool NamesStage(IReadOnlyDictionary<string, string> record, string state, string direction, string population) =>
        record.GetValueOrDefault(state) is KeyMoveStates.Off or KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done &&
        record.GetValueOrDefault(direction) is "none" or MoverPasses.Forward or MoverPasses.Reverse &&
        record.GetValueOrDefault(population) is "0" or "1";

    private static long EpochOf(IReadOnlyDictionary<string, string> record) => long.Parse(record[StateFields.Ep], CultureInfo.InvariantCulture);

    private static RecoveryResult Refused(string reason) => new(RecoveryOutcome.StateChanged, Detail: reason);

    // The claim outlives the state, and only a state that names its token can close or release it. A group past off whose claim is gone gets a new token, which the leader opens as it does for a claim a failover lost.
    private static (StateTarget Target, RecoveryResult? Refusal) WithRouterClaim(
        StateTarget target, in RecoveryEvidence evidence, ClaimValue? claim, IReadOnlyDictionary<string, string>[] found)
    {
        if (claim is { IsMalformed: true })
        {
            return (target, Refused(ClaimMalformed));
        }

        if (SettledEpoch(claim) > evidence.CommittedEp)
        {
            return (target, Refused(RecordsBehind));
        }

        var token = claim is { Status: not ClaimGrammar.Idle } ? claim.Token : null;
        target = target with { Claim = token, Move = token is null ? null : claim!.Descriptor };
        return evidence.State == KeyMoveStates.Off ? EndedOff(target, evidence.CommittedEp, claim, found) : (target with { Claim = token ?? MoveScripts.NewNonce() }, null);
    }

    // An abandon of a done move turns the group off first and deletes its in-place keys after, and its claim is settled last. The keys are deleted again only when the claim proves that the abandon had not ended:
    // a second purge would take what was written since, and a claim released before the first one would let a new move start over the old keys.
    private static (StateTarget Target, RecoveryResult? Refusal) EndedOff(StateTarget target, long committed, ClaimValue? claim, IReadOnlyDictionary<string, string>[] found)
    {
        var open = claim is { Status: ClaimGrammar.Open };
        if (!PurgeEnded(committed, claim, found, out var abandoned))
        {
            return abandoned && open
                ? (target with { Set = [.. target.Set ?? [], (StateFields.ColdStart, claim!.Token)] }, null)
                : (target, Refused(PurgeUnknown));
        }

        return (open ? target with { Release = $"{claim!.Token}:{target.Ep}:{KeyMoveStates.Off}" } : target, null);
    }

    // The committed record names the stage before off. Only a done one leaves a purge. Off, as after a rebuild, or a record that a later write replaced leaves it open whether one was due.
    private static bool PurgeEnded(long committed, ClaimValue? claim, IReadOnlyDictionary<string, string>[] found, out bool abandoned)
    {
        var before = found.Where(record => EpochOf(record) == committed && record[StateFields.Durable] == "1").Select(record => record.GetValueOrDefault(PreviousState)).Distinct().ToArray();
        abandoned = before.Contains(KeyMoveStates.Done);

        // No start runs before the purge has ended.
        var started = Array.Exists(found, record => EpochOf(record) > committed && record.GetValueOrDefault(StateFields.State) is { } tried && tried != KeyMoveStates.Off);
        if (started || claim?.Cert == $"{committed}:{KeyMoveStates.Off}")
        {
            return true;
        }

        var known = before.Length > 0 && Array.TrueForAll(before, state => state is not (null or KeyMoveStates.Off));
        return !abandoned && (known || claim is { Status: ClaimGrammar.Idle });
    }

    // A state between preparing and copied proves the move by its claim, so one that no side shows cannot be made up. An off state ends the claims that were left open, under its own epoch.
    private static (StateTarget Target, RecoveryResult? Refusal) WithInstanceClaims(
        StateTarget target, in RecoveryEvidence evidence, InstanceClaims held, IReadOnlyDictionary<string, string>[] found)
    {
        var committed = evidence.CommittedEp;
        if (held.SrcMalformed || held.MirrorMalformed)
        {
            return (target, Refused(ClaimMalformed));
        }

        if (Math.Max(SettledEpoch(held.Src), SettledEpoch(held.Mirror)) > committed)
        {
            return (target, Refused(RecordsBehind));
        }

        if (evidence.State != KeyMoveStates.Off)
        {
            return RecoverableClaim(held) is { } claim
                ? (target with { Claim = claim.Token, Move = claim.Descriptor }, null)
                : (target, Refused(ClaimMissing));
        }

        // Only an earlier build turned a done instance move off, and no claim tells whether its purge ended.
        if (Array.Exists(found, record => EpochOf(record) == committed && record.GetValueOrDefault(PreviousState) == KeyMoveStates.Done))
        {
            return (target, Refused(PurgeUnknown));
        }

        if (held is not { Src.IsLive: true } and not { Mirror.IsLive: true })
        {
            return (target with { Release = held.Src is { Cert.Length: > 0 } settled ? $"{settled.Token}:{settled.Cert}" : null }, null);
        }

        if (held.Src is not { } source || held.Mirror is not { } mirror || (source.Status, source.Token) != (mirror.Status, mirror.Token))
        {
            return (target, Refused(ClaimMissing));
        }

        return (target with
        {
            Claim = source.Token,
            Move = source.Descriptor,
            Release = source.Status == ClaimGrammar.Open ? $"{source.Token}:{target.Ep}:{KeyMoveStates.Off}" : null,
        }, null);
    }

    // The claim the leader can bring back on both sides: the one side that shows it, when the other shows none or an older one that was released.
    private static ClaimValue? RecoverableClaim(InstanceClaims held)
    {
        var (claim, other) = held.Src is { IsLive: true } ? (held.Src, held.Mirror) : (held.Mirror, held.Src);
        return claim is { IsLive: true } && (other is null || (other.IsLive && other.Token == claim.Token) || InstanceClaimEvidence.IsOlderIdle(other, claim.Token)) ? claim : null;
    }

    private static long SettledEpoch(ClaimValue? claim) =>
        claim is { Cert.Length: > 0 } ? long.Parse(claim.Cert.Split(':')[0], CultureInfo.InvariantCulture) : 0;

    private async Task<(StateTarget Target, RecoveryResult? Refusal)> RebuiltTargetAsync(
        string group, StateRebuild rebuild, StateTarget target, RecoveryEvidence evidence, IReadOnlyDictionary<string, string>[] found, CancellationToken cancellationToken)
    {
        target = target with
        {
            HoldOp = $"state_rebuilt:{rebuild.OperatorId}:{rebuild.Reason}",

            // An older state can hold the mark of an abandon the group has passed. Kept, it would delete the in-place keys of the rebuilt stage.
            Clear = [.. target.Clear ?? [], StateFields.ColdStart],
            Set =
            [
                .. target.Set ?? [],
                (StateFields.RebuildIdentity, rebuild.Id),
                (StateFields.RebuildOperator, rebuild.OperatorId),
                (StateFields.RebuildReason, rebuild.Reason),
                (StateFields.RebuildAt, target.UpdatedAt.ToString(CultureInfo.InvariantCulture)),
            ],
        };
        if (records is InstanceRecordReader)
        {
            // The sequence refuses a done state, which no claim can prove.
            if (evidence.State == KeyMoveStates.Done)
            {
                return (target, null);
            }

            return claims is not null && await claims.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { MirrorKnown: true } held
                ? WithInstanceClaims(target, evidence, held, found)
                : (target, Refused(KeyMoveNode.RedisUnavailable));
        }

        if (ReadRouterClaim is { } read)
        {
            return WithRouterClaim(target, evidence, await read(group, cancellationToken).ConfigureAwait(false), found);
        }

        return evidence.State == KeyMoveStates.Off ? EndedOff(target, evidence.CommittedEp, null, found) : (target, null);
    }

    // The rebuilt state is durable on its primary, and the answer that told whether a replica holds it may have been lost. The write and its wait are repeated, as the leader does.
    private async Task<(KeyMoveRebuildResult Result, string? Detail)> ConfirmRebuildAsync(string group, SequenceOptions sequenceOptions, CancellationToken cancellationToken)
    {
        try
        {
            var repeated = await sequence.ResumeAsync(group, sequenceOptions, cancellationToken).ConfigureAwait(false);
            return repeated.Outcome switch
            {
                TransitionOutcome.Completed => (KeyMoveRebuildResult.NotNeeded, null),
                TransitionOutcome.LeaseLost => (KeyMoveRebuildResult.LeaseBusy, null),
                _ => (KeyMoveRebuildResult.Unknown, null),
            };
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (KeyMoveRebuildResult.Unknown, null);
        }
    }

    // A rebuild that did not complete is told by the state it left: its own identity, or another one with nothing written.
    private async Task<(KeyMoveRebuildResult Result, string? Detail)> ReadBackAsync(string group, StateRebuild rebuild, TransitionResult? transition, CancellationToken cancellationToken)
    {
        StateRecord? stored;
        try
        {
            stored = await store.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (KeyMoveRebuildResult.Unknown, null);
        }

        // A write that applied, or may have, leaves its state, its control records or both. A failover can have taken the state again, so what is stored alone does not show that nothing was written.
        if (stored?.Id == rebuild.Id || transition is null or { TransitUncertain: true } or { TransitApplied: true })
        {
            return (KeyMoveRebuildResult.Unknown, null);
        }

        return transition.Outcome == TransitionOutcome.LeaseLost
            ? (KeyMoveRebuildResult.LeaseBusy, null)
            : (KeyMoveRebuildResult.Refused, transition.Detail ?? transition.Outcome.ToString());
    }
}
