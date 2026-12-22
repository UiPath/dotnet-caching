namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the instance move reads of a group's finished key move on the source: whether an identity is that move's.</summary>
internal interface IFinishedFormatMoves
{
    Task<FormatMoveCheck> CheckAsync(string group, string id, CancellationToken cancellationToken);
}