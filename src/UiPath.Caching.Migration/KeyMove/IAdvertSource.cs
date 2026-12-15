namespace UiPath.Caching.Migration.KeyMove;

internal interface IAdvertSource
{
    Task<IReadOnlyList<NodeAdvert>> ReadAsync(CancellationToken cancellationToken);
}
