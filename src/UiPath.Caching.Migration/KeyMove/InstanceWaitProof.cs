using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Primaries on which the leader proved that a write received a replica acknowledgement.</summary>
internal sealed record InstanceWaitProof(RecordSide Side, ServerGeneration Generation, DateTimeOffset At, IReadOnlyList<EndPoint> Primaries);
