using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The two fence receipts of an exit and the side it keeps.</summary>
internal sealed record ExitPublication(ExitReceipt Source, ExitReceipt Destination, RecordSide Kept)
{
    internal const string KeptSource = "src";
    internal const string KeptDestination = "dst";

    public ExitReceipt KeptReceipt => Kept == RecordSide.Src ? Source : Destination;

    /// <summary>The settle record the exit TRANSIT writes next to the target.</summary>
    public IReadOnlyList<(string Field, string Value)> SettleFields(string id) =>
    [
        (StateFields.ExitSettle, id),
        (StateFields.ExitSettleKept, Kept == RecordSide.Src ? KeptSource : KeptDestination),
        (StateFields.ExitSettleGeneration, KeptReceipt.FencedGeneration),
        (StateFields.ExitSettleSource, Format(Source)),
        (StateFields.ExitSettleDestination, Format(Destination)),
    ];

    private static string Format(ExitReceipt receipt) =>
        string.Create(CultureInfo.InvariantCulture, $"{receipt.Ep}|{receipt.Id}|{receipt.FencedGeneration}");
}
