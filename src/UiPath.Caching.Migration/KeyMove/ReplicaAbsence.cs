namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What follows once no replica of one side has answered the leader of the open instance move for too long.</summary>
/// <param name="goOn">Given the time and the lease term it was counted under, lets the side go on with the primary only once the time is long enough; true when it did.</param>
internal sealed class ReplicaAbsence(ReplicaAbsenceCount count, Func<TimeSpan, long, CancellationToken, Task<bool>> goOn)
{
    /// <inheritdoc cref="ReplicaAbsenceCount.Counting"/>
    public bool Counting => count.Counting;

    /// <inheritdoc cref="ReplicaAbsenceCount.Begin"/>
    public ReplicaProofStart Begin() => count.Begin();

    public void Answered() => count.Answered();

    /// <inheritdoc cref="ReplicaAbsenceCount.Answered(object)"/>
    public void Answered(object run) => count.Answered(run);

    /// <summary>No replica answered a proof of <paramref name="run"/>; true when the side goes on without one. A failure here is only another proof that waits.</summary>
    public async Task<bool> UnansweredAsync(ReplicaProofStart began, object? run, CancellationToken cancellationToken)
    {
        try
        {
            var (unanswered, term) = count.Unanswered(began, run);
            if (!await goOn(unanswered, term, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }

        count.Answered();
        return true;
    }
}
