namespace UiPath.Caching.KeyMove;

/// <summary>The retries, budget and timeout of a durable write's replica wait, and when a failing side stops taking durable writes.</summary>
/// <remarks>Read at registration, so a change needs a restart.</remarks>
internal sealed record InstanceDurableWaitOptions
{
    public int Retries { get; init; } = 2;

    public TimeSpan Budget { get; init; } = TimeSpan.FromSeconds(1);

    public TimeSpan Timeout { get; init; } = TimeSpan.FromMilliseconds(250);

    /// <summary>The unconfirmed waits in a row after which a side takes no durable write until <see cref="Recheck"/> passes.</summary>
    public int FailuresToStop { get; init; } = 2;

    /// <summary>How long a side known to fail sends no durable effect before one write tries the wait again.</summary>
    public TimeSpan Recheck { get; init; } = TimeSpan.FromSeconds(5);

    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegative(Retries);
        ArgumentOutOfRangeException.ThrowIfLessThan(Budget, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfLessThan(Timeout, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfLessThan(FailuresToStop, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(Recheck, TimeSpan.FromMilliseconds(1));
    }
}
