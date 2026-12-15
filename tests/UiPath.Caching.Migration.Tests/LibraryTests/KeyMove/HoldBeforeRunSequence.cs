using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Runs a hook once, after the driver's last check and before the publication: a hold that lands in that gap.
internal sealed class HoldBeforeRunSequence(ITransitionSequence inner) : ITransitionSequence
{
    public Func<StateTarget, Task>? BeforeRun { get; set; }

    public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
        inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

    public TransitionResult? CheckPreparation(StateRecord state, string target, string direction) => inner.CheckPreparation(state, target, direction);

    public async Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        if (BeforeRun is { } hook)
        {
            BeforeRun = null;
            await hook(target);
        }

        return await inner.RunAsync(group, expected, target, sequence, cancellationToken);
    }

    public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken) =>
        inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);

    public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken) =>
        inner.ResumeAsync(group, sequence, cancellationToken);
}
