using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

// Runs a single-server sequence as a staged exit: the publication leaves the exit pending, and the confirmation completes it.
internal sealed class ExitProbeSequence(ITransitionSequence inner) : ITransitionSequence, IStagedExitSequence
{
    public static readonly TransitionResult Clean = new(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean);

    private static readonly TransitionResult Published = new(TransitionOutcome.BarrierStuck, Detail: "the probe stops the exit after its publication");

    public List<string> Calls { get; } = [];

    public TransitionResult? Publication { get; set; }

    public TransitionResult Settle { get; set; } = Clean;

    public TransitionResult? ResumeSettle { get; set; }

    public TransitionResult? Abandon { get; set; }

    public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
        inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

    public Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("run:" + target.State);
        return inner.RunAsync(group, expected, target, sequence, cancellationToken);
    }

    public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("abandon");
        if (Abandon is { } abandon)
        {
            return Task.FromResult(abandon);
        }

        return inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);
    }

    public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("resume");
        if (ResumeSettle is { } settle)
        {
            ResumeSettle = null;
            return Task.FromResult(settle);
        }

        return inner.ResumeAsync(group, sequence, cancellationToken);
    }

    public async Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        Calls.Add("publish");
        if (Publication is { } publication)
        {
            return publication;
        }

        var stopped = sequence with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(Published) };
        (await inner.RunAsync(group, StateExpectation.Holding(copied.Ep, copied.Id, 1), target, stopped, cancellationToken)).Should().Be(Published);
        return Settle;
    }

    public Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        Calls.Add("confirm");
        return inner.ResumeAsync(group, sequence, cancellationToken);
    }
}
