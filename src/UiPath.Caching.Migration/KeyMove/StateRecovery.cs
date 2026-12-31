using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StateRecovery(StateStore store, IStateReader samples, IRecordReader records, ITransitionSequence sequence, TimeProvider time, InstanceClaimReader? claims = null, InstanceClaimRecovery? claimRecovery = null, IInstanceAllowedKeyRecords? allowedRecords = null)
{
    internal const string QuarantineHold = "witness-repair-quarantined";

    private const string ReleaseConfirmation = "release witness quarantine ";

    private static readonly string[] AlwaysCleared = [StateFields.Fg, StateFields.Rg, StateFields.PrevFg, StateFields.PrevRg, StateFields.AllAck, StateFields.T3At, StateFields.Swept, StateFields.CopiedAt, StateFields.DoneAt, StateFields.DryRun, StateFields.HoldAuto];

    internal WiredEvidence? Evidence { get; init; }

    /// <summary>The caches of a group that a move in the simple mode must not hold.</summary>
    internal Func<string, IReadOnlyList<string>, IReadOnlyList<string>>? WithoutRefill { get; init; }

    public async Task<RecoveryResult> RecreateAsync(string group, IReadOnlyList<PeerIdentity> peers, IReadOnlyList<string> registeredCaches, ClaimFields? claim, CancellationToken cancellationToken, SequenceOptions? sequenceOptions = null)
    {
        if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not null)
        {
            return new RecoveryResult(RecoveryOutcome.StateExists);
        }

        if (peers.Count == 0)
        {
            return new RecoveryResult(RecoveryOutcome.NoPeers);
        }

        var identity = peers[0];
        if (peers.Any(p => p != identity))
        {
            return new RecoveryResult(RecoveryOutcome.PeersDisagree);
        }

        if (await AllowedKeysRefusalAsync(group, identity.State, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return unreadable;
        }

        var before = await ReadAdmissionGenerationAsync(cancellationToken).ConfigureAwait(false);
        var sample = await samples.SampleAsync(group, cancellationToken).ConfigureAwait(false);
        var moved = sample is not null && !Matches(sample, identity);
        var mayRecoverOff = records is InstanceRecordReader && identity is { State: KeyMoveStates.Off, Direction: "none" } &&
            sample is { Durable: false, Conflicting: false } && sample.Ep > identity.Ep;
        if (moved && !mayRecoverOff)
        {
            return new RecoveryResult(RecoveryOutcome.RecordsDisagree);
        }

        var (caches, recorded, failure) = await ReadRecreationCachesAsync(group, identity, sample, registeredCaches, cancellationToken).ConfigureAwait(false);
        if (failure is not null)
        {
            return failure;
        }

        claim ??= await ClaimAsync(group, cancellationToken).ConfigureAwait(false);
        var target = BindEvidence(RecreatedTarget(identity, sample, caches, recorded, claim), null);
        if (EvidenceRefusal(group, target, null) is { } weaker)
        {
            return weaker;
        }

        if (records is InstanceRecordReader)
        {
            var (guarded, refusal) = await CheckRecreateWitnessesAsync(group, identity, sample?.Ep ?? identity.Ep, moved, target, before, cancellationToken).ConfigureAwait(false);
            if (refusal is not null)
            {
                return refusal;
            }

            target = guarded;
        }

        var result = await sequence.RunAsync(group, StateExpectation.Absent, target, sequenceOptions, cancellationToken).ConfigureAwait(false);
        await RepairMirrorAsync(group, result, cancellationToken).ConfigureAwait(false);
        return new RecoveryResult(RecoveryOutcome.Done, result);
    }

    /// <summary>Rebuilds the state from the control records of every slot. With no record, the operator names the state and the managed set. The new state keeps no residue counts, so the source fallback stays on, and carries <c>hold:op</c>.</summary>
    public async Task<RecoveryResult> ReassertAsync(string group, string confirm, (string State, string Direction)? named, IReadOnlyList<string>? caches, ClaimFields? claim, CancellationToken cancellationToken, SequenceOptions? sequenceOptions = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(confirm);
        return await ReassertAsync(new ReassertRequest(group, confirm, named, caches, claim, sequenceOptions), cancellationToken).ConfigureAwait(false);
    }

    internal async Task<RecoveryResult> ReassertAsync(ReassertRequest request, CancellationToken cancellationToken)
    {
        var (group, confirm) = (request.Group, request.Confirm);

        // Read the CAS expectation first so a concurrent state change rejects stale evidence.
        var stored = await store.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        if (EvidenceMissing(stored))
        {
            return new RecoveryResult(RecoveryOutcome.StateChanged, Detail: EvidenceMode.LostHold);
        }

        var before = await ReadAdmissionGenerationAsync(cancellationToken).ConfigureAwait(false);
        var (read, admission, readFailure) = await ReadRecoveryControlsAsync(group, before, cancellationToken, rebuild: request.Rebuild is not null).ConfigureAwait(false);
        if (readFailure is not null)
        {
            return readFailure;
        }

        var found = read.Where(r => r.Fields.ContainsKey(StateFields.Ep)).Select(r => r.Fields).ToArray();
        var again = await store.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        if (again?.Identity != stored?.Identity || again?.Durable != stored?.Durable)
        {
            return new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "the state changed while the records were read");
        }

        var releasing = records is InstanceRecordReader && confirm.StartsWith(ReleaseConfirmation, StringComparison.Ordinal);
        var (evidence, failure) = releasing
            ? SelectQuarantineEvidence(confirm, stored)
            : await SelectReassertEvidenceAsync(request, stored, found).ConfigureAwait(false);
        if (failure is not null)
        {
            return failure;
        }

        if (await AllowedKeysRefusalAsync(group, evidence.State, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return unreadable;
        }

        var (repairId, repairConflict) = ReadRepairIdentity(read.Select(record => record.Fields), Math.Max(evidence.Highest, stored?.Ep ?? 0));
        if (records is InstanceRecordReader && repairConflict)
        {
            return new RecoveryResult(RecoveryOutcome.RecordsDisagree, Detail: "the controls have conflicting or older witness repair marks");
        }

        var (target, claimRefusal) = await TargetOfAsync(request, evidence, stored, found, cancellationToken).ConfigureAwait(false);
        if ((claimRefusal ?? EvidenceRefusal(group, target, stored)) is { } refused)
        {
            return refused;
        }

        if (records is InstanceRecordReader)
        {
            var (configured, refusal) = ConfigureInstanceReassert(confirm, request.Named is not null, stored, found, evidence, target, releasing, repairId);
            if (refusal is not null)
            {
                return refusal;
            }

            target = admission?.Apply(configured) ?? configured;
        }

        var expected = ExpectationOf(stored);
        request.Rebuild?.Sent = true;
        var result = await sequence.RunAsync(group, expected, target, request.Sequence, cancellationToken).ConfigureAwait(false);
        await RepairMirrorAsync(group, result, cancellationToken).ConfigureAwait(false);
        return new RecoveryResult(result.Outcome == TransitionOutcome.WitnessRepairQuarantined ? RecoveryOutcome.Quarantined : RecoveryOutcome.Done, result);
    }

    private static (StateTarget Target, RecoveryResult? Refusal) ConfigureInstanceReassert(
        string confirm, bool named, StateRecord? stored, IReadOnlyDictionary<string, string>[] found, RecoveryEvidence evidence, StateTarget target, bool releasing, string? repairId)
    {
        target = KeepSweep(target with { Recovery = true, NamedRecovery = named }, stored, evidence);
        if (releasing)
        {
            return (target with { ReleaseWitnessQuarantine = evidence.CommittedId }, null);
        }

        target = RecordWitnessEvidence(target, stored, evidence.CommittedId, found) with
        {
            UnprovenWitnessRepair = repairId is not null && (stored is not { Durable: true } || stored.Id != repairId),
        };
        return ConfigureQuarantineRequest(confirm, target, stored, repairId);
    }

    // A repair keeps the sweep of the done identity it repairs, so the sweep does not reopen after the source is stopped.
    private static StateTarget KeepSweep(StateTarget target, StateRecord? stored, in RecoveryEvidence evidence) =>
        evidence is { State: KeyMoveStates.Done, Direction: MoverPasses.Forward } && stored is { Swept.Length: > 0 } && stored.Swept == evidence.CommittedId
            ? target with { Clear = [.. (target.Clear ?? []).Where(field => field != StateFields.Swept)], Set = [.. target.Set ?? [], (StateFields.Swept, target.Id)] }
            : target;

    private static (RecoveryEvidence Evidence, RecoveryResult? Failure) SelectQuarantineEvidence(string confirm, StateRecord? stored)
    {
        if (stored is null || !InstanceWitness.IsQuarantined(stored) || confirm != ReleaseConfirmation + stored.Id)
        {
            return (default, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "release requires the exact quarantined state identity"));
        }

        return (new RecoveryEvidence(stored.State, stored.Direction, stored.NPop, stored.Caches, stored.Ep, stored.Ep, stored.Id, stored.Field(StateFields.Fg), stored.Field(StateFields.Rg)), null);
    }

    private static (StateTarget Target, RecoveryResult? Refusal) ConfigureQuarantineRequest(string confirm, StateTarget target, StateRecord? stored, string? repairId)
    {
        const string quarantine = "quarantine witness repair ";
        if (!confirm.StartsWith(quarantine, StringComparison.Ordinal))
        {
            return (target, null);
        }

        if (stored is not null || target.NamedRecovery || repairId is null || confirm != quarantine + repairId)
        {
            return (target, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "quarantine requires the exact surviving repair identity and an absent state hash, with no named stage"));
        }

        return (target with
        {
            QuarantineWitnessRepair = true,
            HoldOp = QuarantineHold,
            Set = [.. target.Set ?? [], (InstanceWitness.QuarantinedRepair, repairId)],
        }, null);
    }

    private static (string? Identity, bool Conflict) ReadRepairIdentity(IEnumerable<IReadOnlyDictionary<string, string>> records, long highest)
    {
        var atHighest = highest.ToString(CultureInfo.InvariantCulture);
        string? identity = null;
        foreach (var record in records)
        {
            if (record.GetValueOrDefault(InstanceWitness.RepairIdentity) is not { Length: > 0 } repair)
            {
                continue;
            }

            if (record.GetValueOrDefault(StateFields.Ep) != atHighest || record.GetValueOrDefault(StateFields.Id) != repair ||
                identity is not null && identity != repair)
            {
                return (null, true);
            }

            identity = repair;
        }

        return (identity, false);
    }

    private static StateTarget RecordWitnessEvidence(
        StateTarget target, StateRecord? stored, string id, IEnumerable<IReadOnlyDictionary<string, string>> records)
    {
        if (stored is { Durable: true } && stored.State == target.State && stored.Direction == target.Direction &&
            (stored.Id == id || id == "0"))
        {
            return target;
        }

        // A surviving control record can describe a repair or exit that DURABLE never adopted.
        return target with
        {
            UnprovenWitnessRepair = records.Any(record => record.GetValueOrDefault(StateFields.Id) == id &&
                record.GetValueOrDefault(InstanceWitness.RepairIdentity) == id),
            UnprovenWitnessExit = target.State == KeyMoveStates.Done ||
                target.State == KeyMoveStates.Off && !ProvesOneCopyOff(target, id, records),
        };
    }

    private static bool ProvesOneCopyOff(StateTarget target, string id, IEnumerable<IReadOnlyDictionary<string, string>> records)
    {
        if (target.Direction != "none" || target.NPop != 0 || id == "0")
        {
            return false;
        }

        var candidates = records.Where(record => record.GetValueOrDefault(StateFields.Id) == id ||
            record.GetValueOrDefault(StateFields.Durable) == "0" && record.GetValueOrDefault("pid") == id).ToArray();
        return candidates.Length != 0 && candidates.All(ProvesOff);

        bool ProvesOff(IReadOnlyDictionary<string, string> record)
        {
            var prior = (record.GetValueOrDefault("pst"), record.GetValueOrDefault("pdir"), record.GetValueOrDefault("pnp"));
            if (record.GetValueOrDefault(StateFields.Id) == id)
            {
                return record.GetValueOrDefault(StateFields.Durable) == "1" &&
                    record.GetValueOrDefault(StateFields.State) == KeyMoveStates.Off &&
                    record.GetValueOrDefault(StateFields.Direction) == "none" &&
                    record.GetValueOrDefault(StateFields.RecordNPop) == "0" &&
                    prior is (KeyMoveStates.Off, "none", "0") or (KeyMoveStates.Preparing or KeyMoveStates.Switching, "fwd", "0");
            }

            return prior is (KeyMoveStates.Off, "none", "0") && record.GetValueOrDefault(StateFields.OffPredecessorProof) == id;
        }
    }

    private static bool Matches(ControlSample sample, PeerIdentity identity) =>
        !sample.Conflicting && sample.Ep == identity.Ep && sample.Id == identity.Id && sample.State == identity.State && sample.Direction == identity.Direction;

    private static bool NewerOrConflicting(IReadOnlyDictionary<string, string> record, PeerIdentity identity)
    {
        var epoch = long.Parse(record[StateFields.Ep], CultureInfo.InvariantCulture);
        return epoch > identity.Ep || epoch == identity.Ep && record.GetValueOrDefault(StateFields.Id) != identity.Id;
    }

    private static bool CanRecreatePreviousOff(StateTarget target, PeerIdentity identity, long highest, IReadOnlyDictionary<string, string>[] records)
    {
        var previousEpoch = identity.Ep.ToString(CultureInfo.InvariantCulture);
        return ProvesOneCopyOff(target, identity.Id, records) && records.All(AgreesWithPrior);

        bool AgreesWithPrior(IReadOnlyDictionary<string, string> record)
        {
            var ep = long.Parse(record[StateFields.Ep], CultureInfo.InvariantCulture);
            if (ep <= identity.Ep)
            {
                return ep < identity.Ep || record.GetValueOrDefault(StateFields.Id) == identity.Id;
            }

            return ep <= highest && record.GetValueOrDefault(StateFields.Durable) == "0" &&
                record.GetValueOrDefault(StateFields.OffPredecessorProof) == identity.Id &&
                record.GetValueOrDefault("pid") == identity.Id && record.GetValueOrDefault("pep") == previousEpoch;
        }
    }

    private static RecoveryEvidence? ReadRecoveryEvidence(IReadOnlyDictionary<string, string>[] found)
    {
        string state;
        string direction;
        int nPop;
        string? recordedFg = null;
        string? recordedRg = null;
        long committedEp;
        string committedId;
        var highest = found.Max(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture));
        var committed = found.Where(r => r.GetValueOrDefault(StateFields.Durable) == "1").ToArray();
        if (committed.Length > 0)
        {
            committedEp = committed.Max(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture));
            var atEp = committed.Where(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture) == committedEp).ToArray();
            if (atEp.Select(r => (r[StateFields.State], r[StateFields.Direction])).Distinct().Count() > 1)
            {
                return null;
            }

            (state, direction, nPop, committedId) = (atEp[0][StateFields.State], atEp[0][StateFields.Direction], ParseNPop(atEp[0], "np"), atEp[0][StateFields.Id]);

            // The generations come from the committed state: an uncommitted reverse never hands its retiring generation to the rebuilt one.
            (recordedFg, recordedRg) = (atEp[0].GetValueOrDefault(StateFields.Fg), atEp[0].GetValueOrDefault(StateFields.Rg));
        }
        else
        {
            // An uncommitted transition supplies its previous state.
            var top = found.First(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture) == highest);
            (state, direction, nPop, committedId) = (top["pst"], top["pdir"], ParseNPop(top, "pnp"), top["pid"]);
            committedEp = long.Parse(top["pep"], CultureInfo.InvariantCulture);
        }

        var gates = found.First(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture) == highest).Keys.Where(k => k.StartsWith("c:", StringComparison.Ordinal)).Select(k => k[2..]);
        return new RecoveryEvidence(state, direction, nPop, StateRecord.EncodeCaches(gates), highest, committedEp, committedId, recordedFg, recordedRg);
    }

    private static StateExpectation ExpectationOf(StateRecord? stored)
    {
        if (stored is null)
        {
            return StateExpectation.Absent;
        }

        return StateExpectation.Holding(stored.Ep, stored.Id, stored.Durable ? 1 : 0);
    }

    private static int DerivedNPop(string state, string direction) => state is KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done || direction == "rev" ? 1 : 0;

    // The generation comes from the committed record; with none shown, a forward run gets a new one, so the markers of the old one are obsolete.
    // The previous-generation fields are written with it, so the abandon of a recovery that stopped before its commit restores them.
    private static List<(string Field, string Value)> GenerationsAfterLoss(string state, string direction, string? recordedFg, string? recordedRg, string newId)
    {
        var set = new List<(string, string)> { (StateFields.RecoveredAs, newId) };
        if (state != KeyMoveStates.Off && direction == "fwd")
        {
            var fg = string.IsNullOrEmpty(recordedFg) ? newId : recordedFg;
            set.Add((StateFields.Fg, fg));
            set.Add((StateFields.PrevFg, fg));
        }
        else if (state == KeyMoveStates.Preparing && direction == "rev" && !string.IsNullOrEmpty(recordedRg))
        {
            set.Add((StateFields.Rg, recordedRg));
            set.Add((StateFields.PrevRg, recordedRg));
        }

        return set;
    }

    // A state that was lost no longer says which standard keys its start accepted. The rebuilt one is given the rules of a start whose purge may delete none,
    // so the purge before copying leaves every standard key it finds and the step holds until they are gone or the move is started again. A state that is still there and current keeps the rules its start stored.
    private static List<(string Field, string Value)> AfterLoss(List<(string Field, string Value)> set, bool lost)
    {
        if (lost)
        {
            set.Add((StateFields.StandardRules, PurgeRules.Encode(0, requireExpiry: true)));
        }

        return set;
    }

    // Whether the stored state is the one the newest control records were written with: the same epoch and the same identity. A state the records have passed, such as one the server restored from an older copy,
    // is the state of an earlier point of the group. What it says of the standard keys a start accepted is not what the move the records show accepted, so it counts as lost for them.
    private static bool WrittenWithNewest(StateRecord stored, IReadOnlyDictionary<string, string>[] found)
    {
        var newest = found.Where(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture) >= stored.Ep).ToArray();
        return newest.Length > 0 && Array.TrueForAll(newest, r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture) == stored.Ep && r.GetValueOrDefault(StateFields.Id) == stored.Id);
    }

    // A start that accepted standard keys leaves its alert in the state under the identity of its transition, and the leader raises it once. A reassert of that same committed state gives it a new identity before the alert was raised,
    // so the alert is bound to the new one. A recovery that rebuilds any other state leaves it: that start is not the state it makes.
    // The control records are committed before the state is marked durable, so the committed records decide, not the mark: a leader that failed between the two left a start that did commit.
    // Only the binding is written. The alert stays as the state holds it when the reassert lands, so one the leader raised and removed in the meantime is not brought back.
    private static List<(string Field, string Value)> WithToleratedAlert(List<(string Field, string Value)> set, in RecoveryEvidence evidence, StateRecord? current, string newId)
    {
        if (current is not null && current.Id == evidence.CommittedId && (current.State, current.Direction) == (evidence.State, evidence.Direction)
            && StageDriver.ToleratedAs(current, newId) is { } binding)
        {
            set.Add((StateFields.StandardToleratedAs, binding));
        }

        return set;
    }

    private static int ParseNPop(IReadOnlyDictionary<string, string> record, string field) =>
        record.TryGetValue(field, out var v) && int.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : 0;

    private static bool HasRecoveryMarker(IReadOnlyDictionary<string, string> fields) =>
        fields.GetValueOrDefault(InstanceWitness.RepairIdentity) is { Length: > 0 } ||
        fields.GetValueOrDefault(StateFields.WitnessQuarantine) is { Length: > 0 } ||
        fields.GetValueOrDefault(StateFields.WitnessQuarantineRelease) is { Length: > 0 };

    private static bool HasControlEpoch(IReadOnlyDictionary<string, string> record) =>
        long.TryParse(record.GetValueOrDefault(StateFields.Ep), NumberStyles.None, CultureInfo.InvariantCulture, out _);

    private static bool ConflictingInstanceEvidence(IReadOnlyDictionary<string, string>[] found, long highest, long committed) =>
        found.GroupBy(r => long.Parse(r[StateFields.Ep], CultureInfo.InvariantCulture))
            .Where(epoch => epoch.Key == highest || epoch.Key == committed)
            .Any(epoch => epoch.Select(r => (r.GetValueOrDefault(StateFields.Id), r.GetValueOrDefault(StateFields.State),
                r.GetValueOrDefault(StateFields.Direction), ParseNPop(r, StateFields.RecordNPop))).Distinct().Skip(1).Any());

    private static (RecoveryEvidence Evidence, RecoveryResult? Failure) SelectInstanceReassertEvidence(
        (string State, string Direction)? named, IReadOnlyList<string>? caches, StateRecord? stored, IReadOnlyDictionary<string, string>[] found)
    {
        var highestControl = found.Select(record => long.Parse(record[StateFields.Ep], CultureInfo.InvariantCulture)).DefaultIfEmpty().Max();
        var basis = NewestDurableEvidence(stored, found, highestControl, out var agrees);
        if (!agrees)
        {
            return (default, new RecoveryResult(RecoveryOutcome.RecordsDisagree));
        }

        var highest = Math.Max(stored?.Ep ?? 0, highestControl);
        if (named is null)
        {
            return basis is { } known
                ? (known with { Highest = highest }, null)
                : (default, new RecoveryResult(RecoveryOutcome.NoRecords));
        }

        if (found.Length > 0 && (basis is not { } survives || (survives.State, survives.Direction) != named.Value))
        {
            return (default, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "the named stage differs from the surviving control evidence"));
        }

        if (basis is null && stored is null && named.Value.State is not (KeyMoveStates.Off or KeyMoveStates.Done))
        {
            return (default, new RecoveryResult(RecoveryOutcome.NoRecords, Detail: "the named stage has no surviving durable evidence"));
        }

        var encoded = caches is not null ? StateRecord.EncodeCaches(caches) : basis?.Encoded;
        if (encoded is null)
        {
            return (default, new RecoveryResult(RecoveryOutcome.NoRecords));
        }

        var (state, direction) = named.Value;
        var nPop = basis is { } held && (held.State, held.Direction) == named ? held.NPop : DerivedNPop(state, direction);
        var previous = basis is { } prior ? StateRecord.FormatPrev(prior.State, prior.Direction, prior.NPop, prior.CommittedEp, prior.CommittedId) : null;
        return (new RecoveryEvidence(state, direction, nPop, encoded, highest, basis?.CommittedEp ?? 0, basis?.CommittedId ?? "0", basis?.Fg, basis?.Rg, previous), null);
    }

    private static RecoveryEvidence? NewestDurableEvidence(StateRecord? stored, IReadOnlyDictionary<string, string>[] found, long highestControl, out bool agrees)
    {
        var candidates = found.Select(DurableControlEvidence).OfType<RecoveryEvidence>().ToList();
        if (stored is { Durable: true })
        {
            candidates.Add(new RecoveryEvidence(stored.State, stored.Direction, stored.NPop, stored.Caches, stored.Ep, stored.Ep, stored.Id, stored.Field(StateFields.Fg), stored.Field(StateFields.Rg)));
        }

        // Records of one epoch agree on the stage, but only a record of the same run also hands its generations on.
        var newest = candidates.OrderByDescending(item => item.CommittedEp).ThenByDescending(item => item.Fg is { Length: > 0 } || item.Rg is { Length: > 0 }).ToArray();
        var committed = newest.FirstOrDefault().CommittedEp;
        agrees = !ConflictingInstanceEvidence(found, highestControl, committed) && newest.Where(item => item.CommittedEp == committed)
            .Select(item => (item.CommittedId, item.State, item.Direction, item.NPop)).Distinct().Take(2).Count() <= 1;
        return newest.Length > 0 ? newest[0] : null;
    }

    private static RecoveryEvidence? DurableControlEvidence(IReadOnlyDictionary<string, string> record)
    {
        var durable = record.GetValueOrDefault(StateFields.Durable) == "1";
        var id = record.GetValueOrDefault(durable ? StateFields.Id : "pid");
        var state = record.GetValueOrDefault(durable ? StateFields.State : "pst");
        var direction = record.GetValueOrDefault(durable ? StateFields.Direction : "pdir");
        if (state is null || direction is null || id is null ||
            !long.TryParse(record.GetValueOrDefault(durable ? StateFields.Ep : "pep"), CultureInfo.InvariantCulture, out var epoch))
        {
            return null;
        }

        // A transition that goes on in the direction of the stage before it keeps that stage's generations; a start does not.
        var written = record.GetValueOrDefault(StateFields.Direction);
        var sameRun = durable || (state != KeyMoveStates.Off && written == direction);
        var forward = sameRun ? record.GetValueOrDefault(StateFields.Fg) : null;
        if (!durable && direction == MoverPasses.Forward && written == "rev")
        {
            // A turn back moves the forward generation to the one it retires, and the stage before it still counts its markers by it.
            forward = record.GetValueOrDefault(StateFields.Rg);
        }

        return new RecoveryEvidence(state, direction, ParseNPop(record, durable ? StateFields.RecordNPop : "pnp"), GatesOf(record), epoch, epoch, id, forward, sameRun ? record.GetValueOrDefault(StateFields.Rg) : null);
    }

    private static string GatesOf(IReadOnlyDictionary<string, string> record) => StateRecord.EncodeCaches(GatedCachesOf(record));

    private static IEnumerable<string> GatedCachesOf(IReadOnlyDictionary<string, string> record) =>
        record.Keys.Where(key => key.StartsWith("c:", StringComparison.Ordinal)).Select(key => key[2..]);

    private async Task<(StateTarget Target, RecoveryResult? Refusal)> CheckRecreateWitnessesAsync(
        string group, PeerIdentity identity, long highest, bool moved, StateTarget target, GenerationPair? before, CancellationToken cancellationToken)
    {
        var (read, admission, readFailure) = await ReadRecoveryControlsAsync(group, before, cancellationToken).ConfigureAwait(false);
        if (readFailure is not null)
        {
            return (target, readFailure);
        }

        if (read.Any(record => HasRecoveryMarker(record.Fields)))
        {
            return (target, new RecoveryResult(RecoveryOutcome.RecordsDisagree, Detail: "a repair or quarantine marker survives on a control"));
        }

        var evidence = read.Select(record => record.Fields).Where(fields => fields.ContainsKey(StateFields.Ep)).ToArray();
        if (moved ? !CanRecreatePreviousOff(target, identity, highest, evidence) : evidence.Any(record => NewerOrConflicting(record, identity)))
        {
            return (target, new RecoveryResult(RecoveryOutcome.RecordsDisagree));
        }

        var recorded = RecordWitnessEvidence(target with { Recovery = true }, null, identity.Id, evidence);
        return (admission?.Apply(recorded) ?? recorded, null);
    }

    private Task<GenerationPair?> ReadAdmissionGenerationAsync(CancellationToken cancellationToken) =>
        records is InstanceRecordReader && sequence is InstanceTransitionSequence instance
            ? instance.ReadRecoveryGenerationAsync(cancellationToken)
            : Task.FromResult<GenerationPair?>(null);

    private async Task<(IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> Read, RecoveryAdmission? Admission, RecoveryResult? Failure)>
        ReadRecoveryControlsAsync(string group, GenerationPair? before, CancellationToken cancellationToken, bool rebuild = false)
    {
        try
        {
            var read = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
            if (rebuild && read.Any(record => record.Fields.Count > 0 && !IsReadable(record.Fields)))
            {
                return ([], null, Refused(RecordsUnreadable));
            }

            if (records is InstanceRecordReader && read.Any(record => record.Fields.Count > 0 && !HasControlEpoch(record.Fields)))
            {
                return ([], null, new RecoveryResult(RecoveryOutcome.RecordsDisagree, Detail: "a surviving control has no readable epoch"));
            }

            if (records is not InstanceRecordReader)
            {
                return (read, null, null);
            }

            if (before is not { } expected || sequence is not InstanceTransitionSequence instance ||
                await instance.CaptureRecoveryAdmissionAsync(group, expected, read, cancellationToken).ConfigureAwait(false) is not { } admission)
            {
                return ([], null, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "the control generation changed during admission"));
            }

            return (read, admission, null);
        }
        catch (Exception ex) when (ex is StackExchange.Redis.RedisException or TimeoutException)
        {
            return ([], null, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: ex.Message));
        }
    }

    private async Task<(RecoveryEvidence Evidence, RecoveryResult? Failure)> SelectReassertEvidenceAsync(
        ReassertRequest request, StateRecord? stored, IReadOnlyDictionary<string, string>[] found)
    {
        if (request.Rebuild is { } rebuild)
        {
            return SelectRebuildEvidence(rebuild, stored, found);
        }

        var (named, caches) = (request.Named, request.Caches);
        if (records is InstanceRecordReader)
        {
            return SelectInstanceReassertEvidence(named, caches, stored, found);
        }

        if (found.Length > 0)
        {
            if (ReadRecoveryEvidence(found) is not { } evidence)
            {
                return (default, new RecoveryResult(RecoveryOutcome.RecordsDisagreeOnDirection));
            }

            if (stored is not null && evidence.Highest < stored.Ep)
            {
                return (default, new RecoveryResult(RecoveryOutcome.StateChanged, Detail: "the records are older than the state"));
            }

            return (evidence, null);
        }

        if (named is null || caches is null)
        {
            return (default, new RecoveryResult(RecoveryOutcome.NoRecords));
        }

        var (state, direction) = named.Value;
        var nPop = DerivedNPop(state, direction);
        var encoded = StateRecord.EncodeCaches(caches);
        var highest = Math.Max(stored?.Ep ?? 0, await store.ServerMicrosecondsAsync(request.Group).ConfigureAwait(false));
        return (new RecoveryEvidence(state, direction, nPop, encoded, highest, highest, "0"), null);
    }

    private async Task<(StateTarget Target, RecoveryResult? Refusal)> TargetOfAsync(
        ReassertRequest request, RecoveryEvidence evidence, StateRecord? stored, IReadOnlyDictionary<string, string>[] found, CancellationToken cancellationToken)
    {
        // A rebuild reads the claims of both sides itself.
        var claim = request.Rebuild is null ? request.Claim ?? await ClaimAsync(request.Group, cancellationToken).ConfigureAwait(false) : null;
        var target = BindEvidence(ReassertedTarget(evidence, stored, found, claim, request.Rebuild?.Id ?? MoveScripts.NewNonce()), stored);
        return request.Rebuild is { } rebuild
            ? await RebuiltTargetAsync(request.Group, rebuild, target, evidence, found, cancellationToken).ConfigureAwait(false)
            : (target, null);
    }

    // The control records do not name the failover evidence. A recovered state names the one this node proves the recovery with, which is that of the move for a node that saw its state before the loss.
    private StateTarget BindEvidence(StateTarget target, StateRecord? stored) => Evidence is { } evidence ? WiredEvidence.Bind(target, evidence.Simple, stored) : target;

    private bool EvidenceMissing(StateRecord? stored) => stored is not null && Evidence?.Judge(stored) is EvidenceVerdict.Wait or EvidenceVerdict.Lost;

    // No start in the simple mode takes these caches, so a move that held one was a strong one: only a node that proves with the strong evidence may bring its state back.
    private RecoveryResult? EvidenceRefusal(string group, StateTarget target, StateRecord? stored) =>
        Evidence is { Simple: true } && target.State != KeyMoveStates.Off && (target.Caches?.Caches ?? stored?.Caches) is { } caches &&
        WithoutRefill?.Invoke(group, StateRecord.DecodeCaches(caches)) is { Count: > 0 } kept
            ? new RecoveryResult(RecoveryOutcome.StateChanged, Detail: $"{KeyMoveGateIds.StartSimpleNeedsOrigin}:{string.Join(',', kept)}")
            : null;

    private StateTarget ReassertedTarget(in RecoveryEvidence evidence, StateRecord? stored, IReadOnlyDictionary<string, string>[] found, ClaimFields? claim, string newId)
    {
        // The current state is the stored one when the newest control records were written with it, and null when there is none or the records have passed it.
        var current = stored is not null && WrittenWithNewest(stored, found) ? stored : null;
        var newEp = Math.Max(evidence.Highest, stored?.Ep ?? 0) + 1;
        var clear = stored?.FieldNames?
            .Where(f => f.StartsWith(StateFields.ResiduePrefix, StringComparison.Ordinal) || f.StartsWith(StateFields.ApprovalPrefix, StringComparison.Ordinal) || AlwaysCleared.Contains(f))
            .ToArray() ?? [];
        return new StateTarget(
            evidence.State,
            evidence.Direction,
            evidence.NPop,
            newEp,
            newId,
            evidence.Previous ?? StateRecord.FormatPrev(evidence.State, evidence.Direction, evidence.NPop, evidence.CommittedEp, evidence.CommittedId),
            time.GetUtcNow().ToUnixTimeMilliseconds(),
            MoveId: newEp,
            Claim: claim?.Token,
            Caches: (evidence.Encoded, StateRecord.HashOfCaches(evidence.Encoded)),
            Move: claim?.Move,
            Release: claim?.Release,
            HoldOp: "reassert",
            Clear: clear,
            Set: WithToleratedAlert(AfterLoss(GenerationsAfterLoss(evidence.State, evidence.Direction, evidence.Fg, evidence.Rg, newId), lost: current is null), evidence, current, newId));
    }

    // Recovery never writes the allowed keys into the state: a move that is mid-flight keeps the record the start wrote, and recovery only checks that it is there and agrees on both servers.
    // An Off state holds no move, and a Done one has had its record deleted once the sweep was confirmed.
    private async Task<RecoveryResult?> AllowedKeysRefusalAsync(string group, string state, CancellationToken cancellationToken)
    {
        if (allowedRecords is null || records is not InstanceRecordReader || state is KeyMoveStates.Off or KeyMoveStates.Done)
        {
            return null;
        }

        return await allowedRecords.ReadAsync(group, cancellationToken).ConfigureAwait(false) is null
            ? new RecoveryResult(RecoveryOutcome.RecordsDisagree, Detail: InstanceMover.AllowedKeysWait)
            : null;
    }

    private async Task<(string Caches, (string? Fg, string? Rg) Recorded, RecoveryResult? Failure)> ReadRecreationCachesAsync(
        string group, PeerIdentity identity, ControlSample? sample, IReadOnlyList<string> registeredCaches, CancellationToken cancellationToken)
    {
        if (identity.State == KeyMoveStates.Off)
        {
            return (StateRecord.EncodeCaches(registeredCaches), default, null);
        }

        if (sample is null)
        {
            return (string.Empty, default, new RecoveryResult(RecoveryOutcome.NeedsReassert));
        }

        // The identity and gates must come from one record read to reject a replacement or empty set.
        var fields = await records.ReadSampledAsync(group, sample, cancellationToken).ConfigureAwait(false);
        var gates = fields.Keys.Where(k => k.StartsWith("c:", StringComparison.Ordinal)).Select(k => k[2..]).ToArray();
        if (fields.GetValueOrDefault(StateFields.Ep) != identity.Ep.ToString(CultureInfo.InvariantCulture) || fields.GetValueOrDefault(StateFields.Id) != identity.Id || gates.Length == 0)
        {
            return (string.Empty, default, new RecoveryResult(RecoveryOutcome.NeedsReassert, Detail: "the record that named the managed set is gone, changed or holds no gate"));
        }

        // Only a committed record hands its generations on.
        var committed = fields.GetValueOrDefault(StateFields.Durable) == "1";
        return (StateRecord.EncodeCaches(gates), committed ? (fields.GetValueOrDefault(StateFields.Fg), fields.GetValueOrDefault(StateFields.Rg)) : default, null);
    }

    private StateTarget RecreatedTarget(PeerIdentity identity, ControlSample? sample, string caches, (string? Fg, string? Rg) recorded, ClaimFields? claim)
    {
        var newEp = Math.Max(identity.Ep, sample?.Ep ?? 0) + 1;
        var newId = MoveScripts.NewNonce();
        return new StateTarget(
            identity.State,
            identity.Direction,
            DerivedNPop(identity.State, identity.Direction),
            newEp,
            newId,
            StateRecord.FormatPrev(identity.State, identity.Direction, DerivedNPop(identity.State, identity.Direction), identity.Ep, identity.Id),
            time.GetUtcNow().ToUnixTimeMilliseconds(),
            MoveId: newEp,
            Claim: claim?.Token,
            Caches: (caches, StateRecord.HashOfCaches(caches)),
            Move: claim?.Move,
            Release: claim?.Release,
            HoldOp: "recreated",
            Set: AfterLoss(GenerationsAfterLoss(identity.State, identity.Direction, recorded.Fg, recorded.Rg, newId), lost: true));
    }

    private Task<ClaimFields?> ClaimAsync(string group, CancellationToken cancellationToken) =>
        claims is null ? Task.FromResult<ClaimFields?>(null) : claims.FieldsAsync(group, cancellationToken);

    private async Task RepairMirrorAsync(string group, TransitionResult result, CancellationToken cancellationToken)
    {
        if (claimRecovery is not null && result.Outcome == TransitionOutcome.Completed)
        {
            await claimRecovery.RefreshAsync(group, await store.ReadAsync(group, cancellationToken).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
        }
    }

    private readonly record struct RecoveryEvidence(string State, string Direction, int NPop, string Encoded, long Highest, long CommittedEp, string CommittedId, string? Fg = null, string? Rg = null, string? Previous = null);
}
