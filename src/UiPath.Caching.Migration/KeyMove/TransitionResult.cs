namespace UiPath.Caching.Migration.KeyMove;

internal sealed record TransitionResult(TransitionOutcome Outcome, bool WaitSkipped = false, string? Detail = null, bool NeedsGateEvidence = false)
{
    /// <summary>The TRANSIT write was sent and no answer came, so it may still apply.</summary>
    public bool TransitUncertain { get; init; }

    /// <summary>The transition stopped after its TRANSIT write applied, or after an attempt of it that may have, so nothing after it says that nothing was written.</summary>
    public bool TransitApplied { get; init; }

    /// <summary>The gate evidence that stopped the transition comes by itself: its scans had not ended, or it ran out and is read anew. Another refusal waits for something that no new read brings.</summary>
    public bool RetriesAtOnce { get; init; }

    public TransitionResult AfterTransit(bool applied) => applied && Outcome != TransitionOutcome.Completed ? this with { TransitApplied = true } : this;
}
