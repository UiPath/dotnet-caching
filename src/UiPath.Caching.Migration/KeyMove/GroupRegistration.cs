namespace UiPath.Caching.Migration.KeyMove;

internal sealed record GroupRegistration(
    string Name,
    bool Flagged,
    bool Listed,
    IReadOnlyList<string>? CacheIds = null,
    bool InstanceMove = false,
    IReadOnlyList<System.Net.DnsEndPoint>? SrcPromotionTargets = null,
    IReadOnlyList<System.Net.DnsEndPoint>? DstPromotionTargets = null);
