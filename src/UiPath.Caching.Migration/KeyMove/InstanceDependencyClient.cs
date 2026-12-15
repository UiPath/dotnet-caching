using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceDependencyClient(EndPoint Endpoint, ClientInfo Client, bool InventoryConnection)
{
    public string Identity => $"{Endpoint}/{Client.Id}";

    public bool ConsumesSource => !InventoryConnection && Client.ClientType != ClientType.Replica && !Client.Flags.HasFlag(ClientFlags.Master);
}
