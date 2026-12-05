using System.Net;
using System.Runtime.CompilerServices;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public class InstanceDependencyClientTests
{
    private static readonly EndPoint Server = new DnsEndPoint("redis.invalid", 6379);

    [Theory]
    [InlineData(ClientFlags.None, 0, true)]
    [InlineData(ClientFlags.Master, 0, false)]
    [InlineData(ClientFlags.ReplicaMonitor, 0, true)]
    [InlineData(ClientFlags.PubSubSubscriber, 1, true)]
    [InlineData(ClientFlags.Replica, 0, false)]
    public void Only_clients_that_are_not_a_replication_link_consume_the_source(ClientFlags flags, int subscriptions, bool consumes) =>
        new InstanceDependencyClient(Server, Client(flags, subscriptions), false).ConsumesSource.Should().Be(consumes);

    [Fact]
    public void The_inventory_connection_never_consumes_the_source() =>
        new InstanceDependencyClient(Server, Client(ClientFlags.None, 0), true).ConsumesSource.Should().BeFalse();

    private static ClientInfo Client(ClientFlags flags, int subscriptions)
    {
        var info = (ClientInfo)RuntimeHelpers.GetUninitializedObject(typeof(ClientInfo));
        typeof(ClientInfo).GetProperty(nameof(ClientInfo.Flags))!.SetValue(info, flags);
        typeof(ClientInfo).GetProperty(nameof(ClientInfo.SubscriptionCount))!.SetValue(info, subscriptions);
        return info;
    }
}
