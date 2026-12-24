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

        await InstanceTransitionSequence.CheckMastersAsync([RoleFails(error)], failures, expected: null, fromSettings: false, Confirms(false), TestContext.Current.CancellationToken);

        failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData(Refused, "ROLE was refused")]
    [InlineData(Unsupported, "ROLE failed")]
    public async Task A_role_error_blocks_the_preflight_when_replicas_are_expected(string error, string detail)
    {
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([RoleFails(error)], failures, expected: 1, fromSettings: true, Confirms(false), TestContext.Current.CancellationToken);

        failures.Should().ContainSingle().Which.Should().Match<PreflightFailure>(f => f.Code == KeyMoveGateIds.DstReplicaUnhealthy && f.Detail.StartsWith(detail));
    }

    // Listed null is a refused ROLE; confirmed is false only for a side whose stored mode says no replica confirms.
    [Theory]
    [InlineData(null, 0, false, null)]
    [InlineData(null, 0, true, null)]
    [InlineData(1, 0, true, null)]
    [InlineData(1, 0, false, KeyMoveGateIds.DstReplicaUnhealthy)]
    [InlineData(2, 1, true, KeyMoveGateIds.DstReplicaUnhealthy)]
    [InlineData(0, 1, true, "replicas_mismatch")]
    [InlineData(null, null, false, null)]
    [InlineData(1, null, true, null)]
    [InlineData(1, null, false, KeyMoveGateIds.DstReplicaUnhealthy)]
    [InlineData(0, null, false, null)]
    [InlineData(0, null, true, null)]
    public async Task A_master_is_judged_by_the_count_and_by_the_mode_of_the_destination(int? expected, int? listed, bool confirmed, string? code)
    {
        var server = listed is { } count ? RoleLists(count) : RoleFails(Refused);
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([server], failures, expected, fromSettings: expected is not null, Confirms(confirmed), TestContext.Current.CancellationToken);

        IEnumerable<string> wanted = code is null ? [] : [code];
        failures.Select(failure => failure.Code).Should().Equal(wanted);
    }

    [Fact]
    public async Task A_disconnected_master_blocks_the_preflight_and_says_what_unblocks_it()
    {
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(false);
        server.EndPoint.Returns(new DnsEndPoint("dst-old", 6379));
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([server], failures, expected: null, fromSettings: false, Confirms(true), TestContext.Current.CancellationToken);

        var failure = failures.Should().ContainSingle().Subject;
        failure.Code.Should().Be(KeyMoveGateIds.DstUnreachable);
        failure.Detail.Should().Contain("dst-old").And.Contain("reconnects or leaves the Dst topology");
        await server.DidNotReceive().RoleAsync(Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_topology_with_no_master_blocks_the_preflight()
    {
        var failures = new List<PreflightFailure>();

        await InstanceTransitionSequence.CheckMastersAsync([], failures, expected: null, fromSettings: false, Confirms(true), TestContext.Current.CancellationToken);

        failures.Should().ContainSingle().Which.Code.Should().Be(KeyMoveGateIds.DstUnreachable);
    }

    private static Func<ValueTask<bool>> Confirms(bool confirmed) => () => ValueTask.FromResult(confirmed);

    private static IServer RoleLists(int replicas)
    {
        var server = Substitute.For<IServer>();
        server.IsConnected.Returns(true);
        server.EndPoint.Returns(new DnsEndPoint("dst-1", 6379));
        server.RoleAsync(Arg.Any<CommandFlags>()).Returns(Task.FromResult(FakeRoles.Master(replicas)));
        return server;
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
