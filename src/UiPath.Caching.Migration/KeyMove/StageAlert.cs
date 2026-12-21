namespace UiPath.Caching.Migration.KeyMove;

/// <summary>An alert a step raises. <paramref name="Recorded"/> is the detail that may be kept in the move's state when it differs from <paramref name="Detail"/>, for instance without key names.</summary>
internal sealed record StageAlert(string Code, string Detail, string? Recorded = null)
{
    public string RecordedDetail => Recorded ?? Detail;
}