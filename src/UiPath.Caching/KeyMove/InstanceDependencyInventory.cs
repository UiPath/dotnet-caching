using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Source dependencies for the operator's stop decision. Class and type counts include SCAN repeats.</summary>
internal sealed record InstanceDependencyInventory(
    IReadOnlyDictionary<InstanceKeyClass, long> Counts,
    IReadOnlyDictionary<RedisType, long> RedisTypes,
    IReadOnlyCollection<InstanceForeignSourceKey> ForeignSourceKeys,
    IReadOnlyList<InstanceDependencyClient> Clients)
{
    public IReadOnlyList<string> Blocking(IReadOnlyCollection<InstanceForeignSourceKey> keysWithDestination, IReadOnlyCollection<string> clientsWithDestination) =>
        [
            .. ForeignSourceKeys.Except(keysWithDestination).Select(key => key.ToString()),
            .. Clients.Where(client => client.ConsumesSource && !clientsWithDestination.Contains(client.Identity)).Select(client => client.Identity),
        ];
}
