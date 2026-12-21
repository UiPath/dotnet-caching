namespace UiPath.Caching.Migration;

/// <summary>What a write reported, and for an unknown outcome how long after sending the command can still land.</summary>
/// <param name="SettleWithin">For <see cref="WriteOutcome.Unknown"/>, the longest the command can stay in flight; the router keeps the key pending for the longer of this and the registration's <c>PendingWindow</c>.</param>
public readonly record struct WriteResult(WriteOutcome Outcome, TimeSpan? SettleWithin = null)
{
    /// <summary>For a conditional write that was not applied: the condition was evaluated and did not hold, so nothing was written. The outcome is <see cref="WriteOutcome.NotSent"/>, and the router answers <see cref="ConditionalWriteResult.ConditionNotMet"/> without trying the other client.</summary>
    public bool ConditionNotMet { get; init; }

    /// <summary>For a conditional write that was not sent because the keys are in a state of a move that does not support it: nothing was written and the caller is to try again later. The outcome is <see cref="WriteOutcome.NotSent"/>, and the router does not try the other client.</summary>
    internal bool ConditionUnavailable { get; init; }

    internal bool RemovedValue { get; init; }

    public static implicit operator WriteResult(WriteOutcome outcome) => FromOutcome(outcome);

    public static WriteResult FromOutcome(WriteOutcome outcome) => new(outcome);

    public static WriteResult UnknownWithin(TimeSpan settleWithin) => new(WriteOutcome.Unknown, settleWithin);
}
