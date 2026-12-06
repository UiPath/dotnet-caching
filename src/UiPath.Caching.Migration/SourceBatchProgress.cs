namespace UiPath.Caching.Migration;

/// <summary>Tracks the send and outcome of each source batch command, even if the batch does not finish.</summary>
/// <remarks>Record progress during the batch call. The router ignores reports after it has taken the final snapshot. Commands that can finish after the call exits stay unknown.</remarks>
public sealed class SourceBatchProgress
{
    private readonly WriteResult?[] _outcomes;
    private readonly Lock _gate = new();
    private bool _reported;
    private bool _sealed;

    /// <summary>Creates a progress tracker for a batch of the specified size, including when testing a source adapter independently.</summary>
    public SourceBatchProgress(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        _outcomes = new WriteResult?[count];
    }

    /// <summary>Call before dispatch can occur. The bound covers how long the command could still land after the batch exits.</summary>
    public void Sending(int index, TimeSpan settleWithin)
    {
        lock (_gate)
        {
            if (_sealed)
            {
                return;
            }

            ArgumentOutOfRangeException.ThrowIfLessThan(settleWithin, TimeSpan.Zero);
            Record(index, WriteResult.UnknownWithin(settleWithin));
        }
    }

    /// <summary>Records a definitive outcome or retains the send bound for an uncertain outcome.</summary>
    public void Complete(int index, WriteResult result)
    {
        lock (_gate)
        {
            if (!_sealed)
            {
                Record(index, result);
            }
        }
    }

    internal static bool IsSourceBatchOutcome(WriteOutcome outcome) =>
        outcome is WriteOutcome.Committed or WriteOutcome.NotSent or WriteOutcome.Unknown;

    internal WriteResult[] Seal(WriteResult[]? reply = null)
    {
        lock (_gate)
        {
            _sealed = true;
            if (reply is not null)
            {
                for (var i = 0; i < reply.Length; i++)
                {
                    var result = reply[i];
                    if (IsSourceBatchOutcome(result.Outcome))
                    {
                        Record(i, result);
                    }
                    else if (_outcomes[i] is not { Outcome: WriteOutcome.Committed or WriteOutcome.NotSent })
                    {
                        Record(i, new WriteResult(WriteOutcome.Unknown, result.SettleWithin));
                    }
                }
            }

            var snapshot = new WriteResult[_outcomes.Length];
            var unreported = _reported ? WriteOutcome.NotSent : WriteOutcome.Unknown;
            for (var i = 0; i < snapshot.Length; i++)
            {
                snapshot[i] = _outcomes[i] ?? unreported;
            }

            return snapshot;
        }
    }

    private void Record(int index, WriteResult result)
    {
        if (result.Outcome == WriteOutcome.Unknown && _outcomes[index]?.SettleWithin is { } sent &&
            (result.SettleWithin is null || result.SettleWithin < sent))
        {
            result = WriteResult.UnknownWithin(sent);
        }

        _outcomes[index] = result;
        _reported = true;
    }
}
