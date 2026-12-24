namespace UiPath.Caching.Migration.KeyMove;

internal interface IInstanceClaimSteps : IMoveClaim
{
    Task<ClaimOutcome> CloseAsync(string group, string token, CancellationToken cancellationToken);

    Task<ClaimOutcome> RecoverIdleAsync(string group, string token, string certificate, Func<CancellationToken, Task<bool>> stillOff, CancellationToken cancellationToken);

    Task<ClaimOutcome> RecoverClosedAsync(string group, ClaimValue closed, LeaseFence? fence, CancellationToken cancellationToken);

    Task<bool> ReadSettledAsync(string group, ClaimValue settled, CancellationToken cancellationToken);

    /// <summary>Removes the application's replica modes when no instance move is open; a failure is alerted and not thrown.</summary>
    Task RemoveReplicaModesAsync(string group, CancellationToken cancellationToken);
}
