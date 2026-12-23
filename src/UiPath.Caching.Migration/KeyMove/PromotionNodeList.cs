using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The ROLE addresses eligible for promotion, each of which must hold a write. An empty list requires a configured replica-free deployment.</summary>
internal readonly record struct PromotionNodeList(IReadOnlyList<DnsEndPoint>? Targets)
{
    /// <summary>Null when none is registered; the replicas ROLE lists then take its place.</summary>
    public static PromotionNodeList? Registered(IReadOnlyList<DnsEndPoint>? targets) => targets is null ? null : new PromotionNodeList(targets);
}
