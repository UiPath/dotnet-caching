namespace UiPath.Caching.KeyMove;

internal interface ITransitionSequence
{
    TransitionResult? CheckPreparation(StateRecord state, string target, string direction) => null;

    Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken);

    Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken);

    Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken);
}
