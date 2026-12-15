using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The settle record of a published exit, as its TRANSIT stored it.</summary>
internal sealed record ExitSettleRecord(string Id, string CopiedId, long CopiedEp, long FenceEp, RecordSide Kept, string KeptGeneration, string SourceFenced, string DestinationFenced)
{
    public RecordSide Dropped => Kept == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    public string DroppedFenced => Dropped == RecordSide.Src ? SourceFenced : DestinationFenced;

    /// <summary>The open settle of the stored state, or null when it has none or its record is malformed.</summary>
    public static ExitSettleRecord? Of(StateRecord state) => state.Field(StateFields.ExitSettle) == state.Id ? Parse(state) : null;

    /// <summary>The released settle of the stored state: closed, with a confirmed generation that names the state.</summary>
    public static ExitSettleRecord? Released(StateRecord state) =>
        state.Field(StateFields.ExitSettle).Length == 0 && ConfirmedGeneration(state) is not null ? Parse(state) : null;

    public static string? ConfirmedGeneration(StateRecord state) =>
        state.Field(StateFields.ExitSettleConfirmed).Split('|', 2) is [var id, var generation] && id == state.Id && generation.Length > 0 ? generation : null;

    private static ExitSettleRecord? Parse(StateRecord state)
    {
        if (state.Durable ||
            Receipt(state.Field(StateFields.ExitSettleSource)) is not { } source ||
            Receipt(state.Field(StateFields.ExitSettleDestination)) is not { } destination ||
            source.Ep != state.Ep - 1 || destination.Ep != source.Ep || source.Id != destination.Id)
        {
            return null;
        }

        RecordSide? kept = state.Field(StateFields.ExitSettleKept) switch
        {
            ExitPublication.KeptSource => RecordSide.Src,
            ExitPublication.KeptDestination => RecordSide.Dst,
            _ => null,
        };
        var generation = state.Field(StateFields.ExitSettleGeneration);
        return kept is { } side && generation.Length > 0
            ? new ExitSettleRecord(state.Id, source.Id, source.Ep, state.Ep, side, generation, source.Generation, destination.Generation)
            : null;
    }

    private static (long Ep, string Id, string Generation)? Receipt(string text) =>
        text.Split('|') is [var ep, var id, var generation] && long.TryParse(ep, NumberStyles.None, CultureInfo.InvariantCulture, out var epoch) &&
        id.Length > 0 && generation.Length > 0
            ? (epoch, id, generation)
            : null;
}
