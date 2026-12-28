namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Why a move did not store a generated value.</summary>
internal static class FillNotStored
{
    /// <summary>The read could not prove that both copies were absent.</summary>
    internal const string NoEvidence = "no_evidence";

    /// <summary>The read ran under another identity than the fill, or one of the two ran in a state with one copy.</summary>
    internal const string StageChanged = "stage_changed";

    /// <summary>The key changed after the read.</summary>
    internal const string Overtaken = "overtaken";

    /// <summary>A batch reads each key again after its generator, so that read proves nothing about the time before it.</summary>
    internal const string Batch = "batch";

    /// <summary>The reason that keeps a fill from being sent under <paramref name="state"/>, which is the admitted one; null when it may go.</summary>
    internal static string? Refusal(StateRecord state, FillEvidence? evidence, BatchFill batch)
    {
        var side = InstanceWritePrograms.FillSide(state);
        if (batch == BatchFill.TwoCopies || (batch == BatchFill.OneCopy && side is not null))
        {
            return Batch;
        }

        if (side != evidence?.Side || (evidence is not null && evidence.Id != state.Id))
        {
            return StageChanged;
        }

        return evidence is { Usable: false } ? NoEvidence : null;
    }

    /// <summary>The reason in the result of the conditional command; null for a fill that landed, may land or was refused for another cause.</summary>
    internal static string? ReasonOf(InstanceWriteResult result) => result switch
    {
        { Outcome: not InstanceWriteOutcome.NotSent } => null,
        { Reason: InstanceWriteResult.IdentityChanged or InstanceWriteResult.ExitFenced } => StageChanged,
        { Reason: InstanceWriteResult.Existed or InstanceWriteResult.ConditionNotMet } => Overtaken,
        _ => null,
    };
}
