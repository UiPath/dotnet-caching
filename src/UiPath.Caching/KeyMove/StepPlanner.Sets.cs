namespace UiPath.Caching.KeyMove;

internal static partial class StepPlanner
{
    private const string ReceivingNotEmpty = "receiving_not_empty";

    // C9 and the receiving-side checks: the side a step leaves behind holds no set, or an approved discard deletes exactly the sets it holds.
    private static async Task<StepPlan?> SetsLeftAsync(StepInput i, string side, string code, string gate)
    {
        // A node keying a set on the new side hides its sets from a leader that drains only the old layout; over two instances both sides key the same.
        if (!StartGates.SidesOnInstances(i) && StartGates.NewSideSets(i) is { Length: > 0 } newSide)
        {
            return StepPlan.Wait(code, $"{KeyMoveGateIds.SetsNewSideBeforeDone}:{newSide}");
        }

        if (i.SetResidue is null)
        {
            return null;
        }

        var residue = await i.SetResidue(side).ConfigureAwait(false);
        if (residue is null)
        {
            return StepPlan.Wait(code, $"{gate}:{StartGates.InventoryPending}");
        }

        if (residue.IsEmpty)
        {
            return null;
        }

        return Approval.Covers(i.State, residue)
            ? new StepPlan(StepKind.DiscardSets, Discard: (side, residue))
            : StepPlan.Wait(code, $"{gate}:{residue}");
    }

    // Over two instances each stream is retired on its drained side, and marked, once every node acknowledged the copied state.
    private static async Task<StepPlan?> StreamsLeftAsync(StepInput i, string code, string gate) =>
        i.StreamsLeft is { } streams && await streams().ConfigureAwait(false) is { } left ? StepPlan.Wait(code, $"{gate}:{left}") : null;

    // G14 for sets: nothing was added to the new side, so a set there is not the move's and the start refuses it.
    private static async Task<GateFailure?> ReceivingSetsAsync(StepInput i)
    {
        if (i.SetResidue is null)
        {
            return null;
        }

        return await i.SetResidue(DrainSides.New).ConfigureAwait(false) switch
        {
            null => new GateFailure(KeyMoveGateIds.StartReceivingSets, StartGates.InventoryPending),
            { IsEmpty: true } => null,
            var residue => new GateFailure(KeyMoveGateIds.StartReceivingSets, $"{ReceivingNotEmpty}:{residue}"),
        };
    }
}
