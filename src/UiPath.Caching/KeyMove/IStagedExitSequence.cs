namespace UiPath.Caching.KeyMove;

/// <summary>A sequence that runs a two-copy exit through its fences and settle, then commits it on confirmation.</summary>
internal interface IStagedExitSequence
{
    Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken);

    Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken);

    /// <summary>Runs the purge and retires the move's records under one destination generation, then clears the pending sweep of the Off state; false when it must run again.</summary>
    Task<bool> SweepDestinationAsync(string group, string id, Func<CancellationToken, Task> purge, LeaseFence? fence, Func<bool> holdsLease, CancellationToken cancellationToken);
}
