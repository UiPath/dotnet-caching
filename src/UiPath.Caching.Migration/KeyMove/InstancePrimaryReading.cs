using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstancePrimaryReading(RecordSide Side, DateTimeOffset At, EndPoint Endpoint, int? ConnectedReplicas = 0, bool? AppendOnly = null)
{
    /// <summary>The replicas the primary is to have; null when nothing says.</summary>
    public int? ExpectedReplicas { get; init; }

    public bool ExpectedFromSettings { get; init; }
}
