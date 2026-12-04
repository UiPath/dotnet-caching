using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private static bool RecoveryTargetOrAbsent(StateRecord target, IReadOnlyDictionary<string, string> fields) =>
        fields.Count == 0 ||
        (fields.GetValueOrDefault(StateFields.Ep) == target.Ep.ToString(CultureInfo.InvariantCulture) &&
         fields.GetValueOrDefault(StateFields.Id) == target.Id && fields.GetValueOrDefault(StateFields.State) == target.State &&
         fields.GetValueOrDefault(StateFields.Direction) == target.Direction &&
         fields.GetValueOrDefault(StateFields.RecordNPop) == target.NPop.ToString(CultureInfo.InvariantCulture));

    private async Task<TransitionResult?> PrepareRecoveryAdmissionAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        episode.RefreshAdmission = false;
        if (!RecoveryAdmission.Required(state))
        {
            return null;
        }

        var live = await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false);
        if (episode.Admission is { } captured && live == captured.Generations)
        {
            return episode.PastMarker || captured.Digest == state.Field(StateFields.RecoveryAdmission) ? null : AdmissionChanged();
        }

        if (live is not { } before || episode.Admission is not null && !episode.PastMarker)
        {
            return AdmissionChanged();
        }

        var refreshed = await ReadRecoveryAdmissionAsync(group, state, before, episode.PastMarker, cancellationToken).ConfigureAwait(false);
        if (refreshed is null || !episode.PastMarker && refreshed.Digest != state.Field(StateFields.RecoveryAdmission))
        {
            return AdmissionChanged();
        }

        episode.Admission = refreshed;
        return null;
    }

    private async Task<RecoveryAdmission?> ReadRecoveryAdmissionAsync(
        string group, StateRecord state, GenerationPair before, bool pastMarker, CancellationToken cancellationToken)
    {
        var reader = new InstanceRecordReader(Reader(RecordSide.Src), Reader(RecordSide.Dst), views.Changes);
        try
        {
            var live = await reader.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
            if (pastMarker && (live.All(control => control.Fields.Count == 0) || live.Any(control => !RecoveryTargetOrAbsent(state, control.Fields))))
            {
                return null;
            }

            return await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false) == before ? RecoveryAdmission.From(before, live) : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }

        ControlRecordReader Reader(RecordSide side) => new(conns.Barrier(side), placement.Names(side));
    }
}
