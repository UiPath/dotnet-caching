using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>The registered ROLE addresses eligible for promotion. An unspecified list requires a configured replica-free deployment.</summary>
/// <param name="Targets">Every node of the instance, the first primary included, as ROLE advertises it. The primary written to is dropped only on the same address text or IP and port, so one reached by host name stays expected.</param>
internal readonly record struct PromotionRoster(IReadOnlyList<DnsEndPoint>? Targets);
