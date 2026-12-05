namespace UiPath.Caching.KeyMove;

internal interface IInstanceClaimSteps : IMoveClaim
{
    Task<ClaimOutcome> CloseAsync(string group, string token, CancellationToken cancellationToken);

    Task<ClaimOutcome> RecoverIdleAsync(string group, string token, string certificate, Func<CancellationToken, Task<bool>> stillOff, CancellationToken cancellationToken);

    Task<bool> ReadSettledAsync(string group, ClaimValue settled, CancellationToken cancellationToken);
}
