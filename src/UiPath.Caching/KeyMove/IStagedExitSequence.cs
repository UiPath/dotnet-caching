namespace UiPath.Caching.KeyMove;

/// <summary>A sequence that runs a two-copy exit through its fences and settle, then commits it on confirmation.</summary>
internal interface IStagedExitSequence
{
    Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken);

    Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken);
}
