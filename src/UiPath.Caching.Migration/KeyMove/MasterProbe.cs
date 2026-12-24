namespace UiPath.Caching.Migration.KeyMove;

internal sealed record MasterProbe(int? ConnectedReplicas, string? MaxmemoryPolicy)
{
    /// <summary>The server's refusal of <c>ROLE</c>, which leaves the connected replicas unknown.</summary>
    public RedisServerException? RoleRefusal { get; init; }
}
