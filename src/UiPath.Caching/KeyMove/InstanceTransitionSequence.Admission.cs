using System.Globalization;
using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal async Task<RecoveryAdmission?> CaptureRecoveryAdmissionAsync(
        string group, GenerationPair before, IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> controls, CancellationToken cancellationToken)
    {
        var owners = new Dictionary<(RecordSide Side, int Slot), ServerGeneration>();
        return await CaptureOwnersAsync(RecordSide.Src, before.Src).ConfigureAwait(false) &&
            await CaptureOwnersAsync(RecordSide.Dst, before.Dst).ConfigureAwait(false) &&
            await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false) == before
                ? RecoveryAdmission.From(before, controls, owners)
                : null;

        async Task<bool> CaptureOwnersAsync(RecordSide side, ServerGeneration admitted)
        {
            if (!admitted.RunId.Contains(',', StringComparison.Ordinal))
            {
                return true;
            }

            var database = conns.Barrier(side);
            var known = new Dictionary<EndPoint, ServerGeneration>();
            foreach (var batch in placement.Control(side, group).Chunk(ReadBatch))
            {
                var reads = batch.Select(control => database.IdentifyEndpointAsync(control.Key, Master));
                var endpoints = await Task.WhenAll(reads).WaitAsync(cancellationToken).ConfigureAwait(false);
                var slots = batch.Zip(endpoints, static (control, endpoint) => (control.Slot, endpoint));
                if (!await RecordOwnersAsync(side, admitted, database, known, slots, owners, cancellationToken).ConfigureAwait(false))
                {
                    return false;
                }
            }

            return true;
        }
    }

    private static async Task<bool> RecordOwnersAsync(
        RecordSide side,
        ServerGeneration admitted,
        IDatabase database,
        Dictionary<EndPoint, ServerGeneration> known,
        IEnumerable<(int Slot, EndPoint? Endpoint)> slots,
        Dictionary<(RecordSide Side, int Slot), ServerGeneration> owners,
        CancellationToken cancellationToken)
    {
        foreach (var (slot, at) in slots)
        {
            if (at is not { } endpoint ||
                await ReadOwnerGenerationAsync(database, endpoint, admitted, known, cancellationToken).ConfigureAwait(false) is not { } generation)
            {
                return false;
            }

            owners.Add((side, slot), generation);
        }

        return true;
    }

    private static async Task<ServerGeneration?> ReadOwnerGenerationAsync(
        IDatabase database, EndPoint endpoint, ServerGeneration admitted, Dictionary<EndPoint, ServerGeneration> known, CancellationToken cancellationToken)
    {
        if (known.TryGetValue(endpoint, out var saved))
        {
            return saved;
        }

        var info = await RedisGenerationInfo.ReadAsync(database.Multiplexer.GetServer(endpoint), cancellationToken).ConfigureAwait(false);
        if (RedisGenerationInfo.ParsePrimary(info) is not { } generation || !admitted.Includes(generation.RunId, generation.ReplicationId))
        {
            return null;
        }

        known.Add(endpoint, generation);
        return generation;
    }

    private static bool IsPendingBootstrap(StateRecord state) => !state.Durable && state.Field(StateFields.FreshInstance) == state.Id;

    private static string BootstrapGenerationProof(GenerationPair pair) => pair.Src.ControlProof() + "/" + pair.Dst.ControlProof();

    private static StateTarget BindBootstrapAdmission(StateTarget target, RecoveryAdmission admission) => admission.Apply(target with
    {
        Set = [.. target.Set ?? [], (StateFields.BootstrapGenerations, BootstrapGenerationProof(admission.Generations))],
    });

    private static bool IsRecoveryTarget(StateRecord target, IReadOnlyDictionary<string, string> fields) =>
        fields.GetValueOrDefault(StateFields.Ep) == target.Ep.ToString(CultureInfo.InvariantCulture) &&
        fields.GetValueOrDefault(StateFields.Id) == target.Id && fields.GetValueOrDefault(StateFields.State) == target.State &&
        fields.GetValueOrDefault(StateFields.Direction) == target.Direction &&
        fields.GetValueOrDefault(StateFields.RecordNPop) == target.NPop.ToString(CultureInfo.InvariantCulture);

    private static bool RecoveryTargetOrAbsent(StateRecord target, IReadOnlyDictionary<string, string> fields) =>
        fields.Count == 0 || IsRecoveryTarget(target, fields);

    // An admission under unchanged generations holds past the marker, or while it matches the stored digest directly or through the receipts.
    private static bool KeepsAdmission(StateRecord state, Episode episode, RecoveryAdmission captured)
    {
        var stored = state.Field(StateFields.RecoveryAdmission);
        var matched = episode.MatchedAdmission is { } match && ReferenceEquals(match.Admission, captured) && match.Digest == stored;
        return episode.PastMarker || matched || captured.Digest() == stored;
    }

    private static bool MatchesPendingAdmission(
        StateRecord state, IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> live, RecoveryAdmission admission)
    {
        if (state.Field(StateFields.RecoverySourceAdmission).Length == 0)
        {
            return admission.LegacyDigest() == state.Field(StateFields.RecoveryAdmission);
        }

        var receipts = new Dictionary<(RecordSide Side, int Slot), string>();
        foreach (var (side, slot, fields) in live)
        {
            if (IsRecoveryTarget(state, fields) && fields.GetValueOrDefault(StateFields.RecoveryControlReceipt) is { } receipt)
            {
                receipts[(side, slot)] = receipt;
            }
        }

        return admission.Digest(receipts) == state.Field(StateFields.RecoveryAdmission);
    }

    private static bool CanResumeCommittedRecovery(
        StateRecord state, IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> live, RecoveryAdmission admission)
    {
        if (!live.Any(control => IsRecoveryTarget(state, control.Fields)))
        {
            // A first state with every control absent, as a replace leaves it, rewrites them from the absence it was admitted on.
            return IsPendingBootstrap(state) && live.All(static control => control.Fields.Count == 0);
        }

        if (live.All(control => RecoveryTargetOrAbsent(state, control.Fields)))
        {
            return true;
        }

        var checkpoint = InstanceWitness.NeedsCheckpoint(state);
        var quarantine = state.Field(InstanceWitness.QuarantineRelease) == state.Id ? InstanceGateApproval.PreviousState(state) : null;
        var sourceProven = admission.Src.Count == 1 && admission.Src.Values.Single() is var source &&
            (source.CanReinstall || IsReleasedQuarantinePredecessor(source, quarantine)) &&
            admission.SourceDigest == state.Field(StateFields.RecoverySourceAdmission) &&
            live.Any(control => control.Side == RecordSide.Dst && IsRecoveryTarget(state, control.Fields));
        var destinationProofs = RecoveryAdmission.ReadDestinationProofs(state.Field(StateFields.RecoveryDestinationAdmission));
        return live.All(control => RecoveryTargetOrAbsent(state, control.Fields) || CanReinstall(control.Side, control.Slot));

        bool CanReinstall(RecordSide side, int slot)
        {
            if (side == RecordSide.Src)
            {
                return sourceProven;
            }

            var predecessor = admission.Dst[slot];
            return checkpoint && (predecessor.CanReinstall || IsReleasedQuarantinePredecessor(predecessor, quarantine)) &&
                destinationProofs.Contains(RecoveryAdmission.DestinationProof(slot, predecessor));
        }
    }

    private static bool IsReleasedQuarantinePredecessor(RecoveryControlIdentity control, StateRecord? predecessor) =>
        predecessor is not null && control.IsQuarantinePredecessor(predecessor.Id, predecessor.Ep.ToString(CultureInfo.InvariantCulture));

    private async Task<(RecoveryAdmission? Admission, string Refusal)> CaptureEmptyBootstrapAdmissionAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            if (BoundPublicationControl(group) is null)
            {
                return (null, "no_bound_control");
            }

            if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
            {
                return (null, "generation_unreadable");
            }

            var source = new ControlRecordReader(conns.Barrier(RecordSide.Src), placement.Names(RecordSide.Src));
            var destination = new ControlRecordReader(conns.Barrier(RecordSide.Dst), placement.Names(RecordSide.Dst));
            var records = new InstanceRecordReader(source, destination, views.Changes);
            var controls = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
            if (controls.Any(record => record.Fields.Count > 0))
            {
                return (null, RecordSurvives);
            }

            var admission = await CaptureRecoveryAdmissionAsync(group, before, controls, cancellationToken).ConfigureAwait(false);
            return (admission, admission is null ? GenerationChanged : string.Empty);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (null, RedisUnavailable);
        }
    }

    private async Task<TransitionResult?> PrepareRecoveryAdmissionAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        episode.RefreshAdmission = false;
        if (!RecoveryAdmission.Required(state))
        {
            return IsPendingBootstrap(state) ? AdmissionChanged() : null;
        }

        var live = await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false);
        if (!episode.PastMarker && IsPendingBootstrap(state) && (live is not { } pair || state.Field(StateFields.BootstrapGenerations) != BootstrapGenerationProof(pair)))
        {
            return AdmissionChanged();
        }

        if (episode.Admission is { } captured && live == captured.Generations)
        {
            return KeepsAdmission(state, episode, captured) ? null : AdmissionChanged();
        }

        if (live is not { } before || episode.Admission is not null && !episode.PastMarker)
        {
            return AdmissionChanged();
        }

        var refreshed = await ReadRecoveryAdmissionAsync(group, state, before, episode.PastMarker, cancellationToken).ConfigureAwait(false);
        if (refreshed is null)
        {
            return AdmissionChanged();
        }

        // The live controls already carry this transition's writes, so the digest only matches through their receipts.
        episode.Admission = refreshed;
        episode.MatchedAdmission = (refreshed, state.Field(StateFields.RecoveryAdmission));
        return null;
    }

    private async Task<RecoveryAdmission?> ReadRecoveryAdmissionAsync(
        string group,
        StateRecord state,
        GenerationPair before,
        bool pastMarker,
        CancellationToken cancellationToken,
        Func<RecoveryAdmission, bool>? allowInterruptedRecovery = null)
    {
        try
        {
            var live = await ReadAdmissionControlsAsync(group, cancellationToken).ConfigureAwait(false);
            if (await CaptureRecoveryAdmissionAsync(group, before, live, cancellationToken).ConfigureAwait(false) is not { } admission)
            {
                return null;
            }

            var admitted = pastMarker
                ? CanResumeCommittedRecovery(state, live, admission)
                : MatchesPendingAdmission(state, live, admission) || allowInterruptedRecovery?.Invoke(admission) == true;
            return admitted ? admission : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    private Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAdmissionControlsAsync(string group, CancellationToken cancellationToken)
    {
        var reader = new InstanceRecordReader(Reader(RecordSide.Src), Reader(RecordSide.Dst), views.Changes);
        return reader.ReadAllAsync(group, cancellationToken);

        ControlRecordReader Reader(RecordSide side) => new(conns.Barrier(side), placement.Names(side));
    }
}
