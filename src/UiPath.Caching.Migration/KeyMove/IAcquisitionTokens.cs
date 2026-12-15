namespace UiPath.Caching.Migration.KeyMove;

internal interface IAcquisitionTokens
{
    Task<AcquisitionToken?> ReadAsync(string group, CancellationToken cancellationToken);

    Task<bool> WriteAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken);

    Task<bool> MarkSrcUncertainAsync(string group, LeaseFence? fence, CancellationToken cancellationToken);

    Task<bool> ClearAsync(string group, LeaseFence? fence, CancellationToken cancellationToken);

    Task<bool> ClearOwnedAsync(string group, string token, bool uncertaintyOnly, LeaseFence? fence, CancellationToken cancellationToken);

    Task<bool> ClearReleasedAsync(string group, StateRecord state, LeaseFence? fence, CancellationToken cancellationToken) => Task.FromResult(false);

    Task<AcquisitionHold> HoldsAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken);
}
