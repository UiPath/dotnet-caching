namespace UiPath.Caching.Migration.KeyMove;

internal interface ITransitionSequence
{
    /// <summary>Checks the state primary before acquiring a new claim. The instance sequence always guards claim publication.</summary>
    Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken);

    TransitionResult? CheckPreparation(StateRecord state, string target, string direction) => null;

    Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken);

    Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken);

    Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken);
}
