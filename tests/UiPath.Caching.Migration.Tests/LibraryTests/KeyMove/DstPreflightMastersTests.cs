using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The per-master part of dst_preflight, without a Redis server.</summary>
public sealed class DstPreflightMastersTests
{
    private const string Refused = "NOPERM this user has no permissions to run the 'role' command";
    private const string Unsupported = "ERR command not supported by this proxy";

    [Theory]
    [InlineData(Refused)]
    [InlineData(Unsupported)]
    public async Task A_role_error_does_not_block_the_preflight_when_no_replica_count_is_expected(string error)
    {
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([RoleFails(error)], failures, expected: null, TestContext.Current.CancellationToken);

        failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData(Refused, "ROLE was refused")]
    [InlineData(Unsupported, "ROLE failed")]
    public async Task A_role_error_blocks_the_preflight_when_replicas_are_expected(string error, string detail)
    {
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([RoleFails(error)], failures, expected: 1, TestContext.Current.CancellationToken);

        failures.Should().ContainSingle().Which.Should().Match<PreflightFailure>(f => f.Code == KeyMoveGateIds.DstReplicaUnhealthy && f.Detail.StartsWith(detail));
    }

    [Fact]
    public async Task A_disconnected_master_blocks_the_preflight_and_says_what_unblocks_it()
    {
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(false);
        server.EndPoint.Returns(new DnsEndPoint("dst-old", 6379));
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([server], failures, expected: null, TestContext.Current.CancellationToken);

        var failure = failures.Should().ContainSingle().Subject;
        failure.Code.Should().Be(KeyMoveGateIds.DstUnreachable);
        failure.Detail.Should().Contain("dst-old").And.Contain("reconnects or leaves the Dst topology");
        await server.DidNotReceive().RoleAsync(Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_topology_with_no_master_blocks_the_preflight()
    {
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([], failures, expected: null, TestContext.Current.CancellationToken);

        failures.Should().ContainSingle().Which.Code.Should().Be(KeyMoveGateIds.DstUnreachable);
    }

    private static IServer RoleFails(string error)
    {
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(true);
        server.EndPoint.Returns(new DnsEndPoint("dst-1", 6379));
        server.RoleAsync(Arg.Any<CommandFlags>()).Returns(Task.FromException<Role>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, error)));
        return server;
    }
}
