namespace UiPath.Caching.KeyMove;

internal static partial class StepPlanner
{
    private const string ReceivingNotEmpty = "receiving_not_empty";

    // C9 and the receiving-side checks: the side a step leaves behind holds no set, or an approved discard deletes exactly the sets it holds.
    private static async Task<StepPlan?> SetsLeftAsync(StepInput i, string side, string code, string gate)
    {
        if (i.SetResidue is null)
        {
            return null;
        }

        var residue = await i.SetResidue(side).ConfigureAwait(false);
        if (residue.IsEmpty)
        {
            return null;
        }

        return Approval.Covers(i.State, residue)
            ? new StepPlan(StepKind.DiscardSets, Discard: (side, residue))
            : StepPlan.Wait(code, $"{gate}:{residue}");
    }

    // G14 for sets: nothing was added to the new side, so a set there is not the move's and the start refuses it.
    private static async Task<GateFailure?> ReceivingSetsAsync(StepInput i)
    {
        if (i.SetResidue is null)
        {
            return null;
        }

        var residue = await i.SetResidue(DrainSides.New).ConfigureAwait(false);
        return residue.IsEmpty ? null : new GateFailure(KeyMoveGateIds.StartReceivingSets, $"{ReceivingNotEmpty}:{residue}");
    }
}
