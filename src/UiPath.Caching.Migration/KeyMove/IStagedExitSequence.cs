namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A sequence that runs a two-copy exit through its fences and settle, then commits it on confirmation.</summary>
internal interface IStagedExitSequence
{
    /// <summary>Scans the witnessed keys of both sides once, before any gate approval or a new checkpoint, and returns the generation pair a clean scan held; null when the scan was not clean. The pair a clean scan of the same state left before, <paramref name="kept"/>, is returned without one while neither server shows another generation.</summary>
    Task<GenerationPair?> ReadExitPrefenceAsync(string group, StateRecord copied, CancellationToken cancellationToken, GenerationPair? kept = null);

    Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, GenerationPair? prefence, CancellationToken cancellationToken);

    Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken);

    /// <summary>Runs the purge and retires the move's records under one destination generation, then clears the pending sweep of the Off state; false when it must run again.</summary>
    Task<bool> SweepDestinationAsync(string group, string id, Func<CancellationToken, Task> purge, LeaseFence? fence, Func<bool> holdsLease, CancellationToken cancellationToken);
}
