using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class MasterScannerLayoutTests
{
    private static readonly EndPoint Owner = new DnsEndPoint("owner.invalid", 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_primary_that_joined_without_slots_while_the_scan_ran_fails_the_scan()
    {
        var scanner = Scanner(Joined(), out _);

        var act = () => scanner.RunWithLayoutAsync((_, _) => Task.FromResult(0), Ct);

        await act.Should().ThrowAsync<RedisException>().WithMessage("*kept changing*");
    }

    [Fact]
    public async Task A_primary_that_joined_without_slots_fails_the_closing_layout_check()
    {
        var scanner = Scanner(Joined(), out var before, closingOnly: true);

        var act = () => scanner.VerifyInstanceLayoutAsync(before, Ct);

        await act.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_layout_changed");
    }

    private static ClusterLayout Joined() => new([
        new MasterLayout(Owner, [new SlotRange(0, HashSlot.Count - 1)], 0),
        new MasterLayout(new DnsEndPoint("joined.invalid", 6379), [], 0),
    ]);

    private static MasterScanner Scanner(ClusterLayout after, out ClusterLayout before, bool closingOnly = false)
    {
        before = new ClusterLayout([new MasterLayout(Owner, [new SlotRange(0, HashSlot.Count - 1)], 0)]);
        var first = before;
        var topology = Substitute.For<IStateTopology>();
        var reads = closingOnly ? 1 : 0;
        topology.ReadInstanceLayoutAsync(Arg.Any<CancellationToken>(), Arg.Any<bool>()).Returns(_ => Task.FromResult(reads++ == 0 ? first : after));
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(true);
        server.IsReplica.Returns(false);
        server.EndPoint.Returns(Owner);
        return new MasterScanner(() => [server], topology, 0, string.Empty, new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.Zero, attempts: 1);
    }
}
