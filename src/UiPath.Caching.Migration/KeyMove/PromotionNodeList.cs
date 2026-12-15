using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The registered ROLE addresses eligible for promotion. An unspecified list requires a configured replica-free deployment.</summary>
internal readonly record struct PromotionNodeList(IReadOnlyList<DnsEndPoint>? Targets);
