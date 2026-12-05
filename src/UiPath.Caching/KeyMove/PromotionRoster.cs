using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>The registered ROLE addresses eligible for promotion. An unspecified roster requires a configured replica-free deployment.</summary>
/// <param name="Targets">The address text and port advertised by Redis ROLE on the primary, such as a replica's advertised IP address.</param>
internal readonly record struct PromotionRoster(IReadOnlyList<DnsEndPoint>? Targets);
