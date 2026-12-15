namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Spaces the pages of the node's own scans.</summary>
internal interface IScanPace
{
    /// <summary>Waits before the next SCAN page of a cursor.</summary>
    ValueTask WaitAsync(CancellationToken cancellationToken);
}
