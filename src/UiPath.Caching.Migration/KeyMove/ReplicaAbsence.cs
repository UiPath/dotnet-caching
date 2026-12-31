namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What follows once no replica of one side has answered the leader of the open instance move for too long.</summary>
/// <param name="goOn">Lets the side go on with the primary only once the time is long enough; true when it did.</param>
internal sealed class ReplicaAbsence(ReplicaAbsenceCount count, Func<TimeSpan, CancellationToken, Task<bool>> goOn)
{
    /// <inheritdoc cref="ReplicaAbsenceCount.Counting"/>
    public bool Counting => count.Counting;

    public void Answered() => count.Answered();

    /// <inheritdoc cref="ReplicaAbsenceCount.Answered(long)"/>
    public void Answered(long began) => count.Answered(began);

    /// <summary>No replica answered a proof that began at <paramref name="began"/>; true when the side goes on without one. A failure here is only another proof that waits.</summary>
    public async Task<bool> UnansweredAsync(long began, CancellationToken cancellationToken)
    {
        try
        {
            if (!await goOn(count.Unanswered(began), cancellationToken).ConfigureAwait(false))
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
