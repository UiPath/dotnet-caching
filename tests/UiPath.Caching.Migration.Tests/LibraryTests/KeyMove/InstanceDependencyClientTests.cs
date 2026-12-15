using System.Net;
using System.Runtime.CompilerServices;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class InstanceDependencyClientTests
{
    private static readonly EndPoint ClientEndpoint = new DnsEndPoint("redis.invalid", 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(ClientFlags.None, 0, true)]
    [InlineData(ClientFlags.Master, 0, false)]
    [InlineData(ClientFlags.ReplicaMonitor, 0, true)]
    [InlineData(ClientFlags.PubSubSubscriber, 1, true)]
    [InlineData(ClientFlags.Replica, 0, false)]
    public void Only_clients_that_are_not_a_replication_link_consume_the_source(ClientFlags flags, int subscriptions, bool consumes) =>
        new InstanceDependencyClient(ClientEndpoint, Client(flags, subscriptions), false).ConsumesSource.Should().Be(consumes);

    [Fact]
    public void The_inventory_connection_never_consumes_the_source() =>
        new InstanceDependencyClient(ClientEndpoint, Client(ClientFlags.None, 0), true).ConsumesSource.Should().BeFalse();

    [Fact]
    public async Task A_replica_is_inspected_with_one_identity_read_before_and_one_after_its_clients()
    {
        var (primary, replica, layout) = Pair();

        var clients = await InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        clients.Select(client => client.Endpoint).Should().BeEquivalentTo([primary.EndPoint, replica.EndPoint]);
        replica.InfoReads.Should().Be(2);
    }

    [Fact]
    public async Task A_replica_whose_identity_changes_while_its_clients_are_read_discards_the_evidence()
    {
        var (primary, replica, layout) = Pair();
        replica.Generation = read => read == 1 ? "run_id:run1\r\nmaster_replid:replid1\r\n" : "run_id:run2\r\nmaster_replid:replid1\r\n";

        var read = () => InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("dependency_inventory_generation_changed");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("command")]
    [InlineData("server")]
    public async Task A_replica_identity_that_cannot_be_read_makes_its_clients_unavailable(string failure)
    {
        var (primary, replica, layout) = Pair();
        replica.Generation = _ => failure switch
        {
            "timeout" => throw new TimeoutException("no INFO"),
            "command" => throw new RedisCommandException("INFO needs admin"),
            _ => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM"),
        };

        var read = () => InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("client_inventory_unavailable:*");
    }

    [Fact]
    public async Task A_replica_report_without_a_process_identity_is_unverified()
    {
        var (primary, replica, layout) = Pair();
        replica.Generation = _ => "master_replid:replid1\r\n";

        var read = () => InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("replica_process_identity_unverified");
    }

    [Fact]
    public async Task A_replica_without_a_client_list_makes_its_clients_unavailable()
    {
        var (primary, replica, layout) = Pair();
        replica.ClientList = () => throw new RedisCommandException("CLIENT LIST needs admin");

        var read = () => InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("client_inventory_unavailable:*");
    }

    [Fact]
    public async Task A_competing_subscription_between_client_reads_stays_a_dependency()
    {
        var subscriptionCount = 1;
        var (primary, replica, layout) = Pair(onProbeSubscription: () => subscriptionCount++);
        var primaryReads = 0;
        primary.ClientList = () =>
        {
            primaryReads++;
            return [Client(ClientFlags.None, 0, 7), Client(ClientFlags.PubSubSubscriber, subscriptionCount, 42)];
        };
        replica.ClientList = () =>
        {
            primaryReads.Should().BePositive();
            // The competing client's subscription changes while the inventory moves to the replica.
            subscriptionCount++;
            return [Client(ClientFlags.None, 0, 5), Client(ClientFlags.PubSubSubscriber, subscriptionCount, 43)];
        };

        var clients = await InstanceDependencyClients.ReadAsync([primary.Server], layout, [primary.Server, replica.Server], Ct);

        clients.Where(client => client.Client.Id is 42 or 43).Should().HaveCount(2).And.OnlyContain(client => client.ConsumesSource);
        clients.Where(client => client.InventoryConnection).Select(client => client.Client.Id).Should().BeEquivalentTo([7L, 5L]);
        primaryReads.Should().Be(1);
    }

    private static (FakeNode Primary, FakeNode Replica, ClusterLayout Layout) Pair(Action? onProbeSubscription = null)
    {
        var primaryEndpoint = new DnsEndPoint("primary", 6379);
        var multiplexer = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetSubscriber)
            ? InterceptingProxy.Wrap<ISubscriber>(null!, (call, _) =>
            {
                if (call.Name == nameof(ISubscriber.SubscribeAsync))
                {
                    onProbeSubscription?.Invoke();
                }

                return call.Name == nameof(ISubscriber.SubscribedEndpoint) ? primaryEndpoint : Task.CompletedTask;
            })
            : throw new NotSupportedException(method.Name));
        var replicaEndpoint = new DnsEndPoint("replica", 6380);
        var primary = new FakeNode(primaryEndpoint, multiplexer, 7) { Replicas = [replicaEndpoint] };
        var replica = new FakeNode(replicaEndpoint, multiplexer, 5) { IsReplica = true };
        var layout = new ClusterLayout([new MasterLayout(primary.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 1)], replicaEndpoints: [replicaEndpoint]);
        return (primary, replica, layout);
    }

    private static ClientInfo Client(ClientFlags flags, int subscriptions, long id = 0)
    {
        var info = (ClientInfo)RuntimeHelpers.GetUninitializedObject(typeof(ClientInfo));
        typeof(ClientInfo).GetProperty(nameof(ClientInfo.Flags))!.SetValue(info, flags);
        typeof(ClientInfo).GetProperty(nameof(ClientInfo.SubscriptionCount))!.SetValue(info, subscriptions);
        typeof(ClientInfo).GetProperty(nameof(ClientInfo.Id))!.SetValue(info, id);
        return info;
    }

    // A server that answers the commands of the client inventory from scripts.
    private sealed class FakeNode
    {
        private int _infoReads;

        public FakeNode(EndPoint endPoint, IConnectionMultiplexer multiplexer, long clientId)
        {
            EndPoint = endPoint;
            ClientList = () => [Client(ClientFlags.None, 0, clientId)];
            Server = InterceptingProxy.Wrap<IServer>(null!, (method, args) => method.Name switch
            {
                "get_EndPoint" => endPoint,
                "get_IsReplica" => IsReplica,
                "get_IsConnected" => true,
                "get_Version" => new Version(7, 4),
                "get_Multiplexer" => multiplexer,
                nameof(IServer.ClientListAsync) => Run(() => Task.FromResult(ClientList())),
                nameof(IServer.ExecuteAsync) => Run(() => Task.FromResult(Execute((string)args[0]!, [.. Arguments(args[1])], clientId))),
                _ => throw new NotSupportedException(method.Name),
            });
        }

        public EndPoint EndPoint { get; }

        public IServer Server { get; }

        public bool IsReplica { get; init; }

        public IReadOnlyList<EndPoint> Replicas { get; init; } = [];

        public Func<int, string> Generation { get; set; } = _ => "run_id:run1\r\nmaster_replid:replid1\r\n";

        public Func<ClientInfo[]> ClientList { get; set; }

        public int InfoReads => Volatile.Read(ref _infoReads);

        private static RedisResult Replica(DnsEndPoint replica) =>
            RedisResult.Create([RedisResult.Create((RedisValue)replica.Host), RedisResult.Create((RedisValue)replica.Port, ResultType.Integer), RedisResult.Create((RedisValue)0, ResultType.Integer)]);

        private static IEnumerable<object> Arguments(object? args) => args is IEnumerable<object> items ? items : [];

        private static Task<T> Run<T>(Func<Task<T>> read)
        {
            try
            {
                return read();
            }
            catch (Exception ex)
            {
                return Task.FromException<T>(ex);
            }
        }

        private RedisResult Execute(string command, object[] args, long clientId) => (command, args) switch
        {
            ("INFO", _) => RedisResult.Create((RedisValue)Generation(Interlocked.Increment(ref _infoReads))),
            ("ROLE", _) => RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0, ResultType.Integer), RedisResult.Create([.. Replicas.Cast<DnsEndPoint>().Select(Replica)])]),
            ("CLIENT", ["INFO"]) => RedisResult.Create((RedisValue)$"id={clientId} addr=10.0.0.9:50000"),
            ("CLIENT", ["ID"]) => RedisResult.Create((RedisValue)clientId, ResultType.Integer),
            _ => throw new NotSupportedException(command),
        };
    }
}
