using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class SideFallbackTests
{
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task An_interleaving_or_disabled_master_selects_watches_for_only_its_side(bool interleaves, bool disabled)
    {
        var a = new FakePrimary(new DnsEndPoint("a", 6379));
        var b = new FakePrimary(new DnsEndPoint("b", 6379))
        {
            LuaTransactionMode = disabled ? "no" : string.Empty,
        };
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var source = new FakeSide(a, b) { AtomicProbeReply = 1 };
        var competitor = new FakeSide(a, b) { AtomicProbeReply = 0, InterleavingEndpoint = interleaves ? b.EndPoint : null };
        var destination = new FakeSide(a) { AtomicProbeReply = 1 };
        var destinationCompetitor = new FakeSide(a) { AtomicProbeReply = 0 };
        var src = await Probe(source, competitor);
        var dst = await Probe(destination, destinationCompetitor);

        src.Masters.Single(m => Equals(m.EndPoint, b.EndPoint)).ScriptAtomic.Should().BeFalse();
        src.MoveScriptsOn(source.Database, "src").UsesScripts.Should().BeFalse();
        dst.MoveScriptsOn(destination.Database, "dst").UsesScripts.Should().BeTrue();
        SideCapabilities.Gate(src, dst).Should().BeEmpty();

        Task<SideCapabilities> Probe(FakeSide side, FakeSide peer) =>
            SideProbe.ProbeAsync(side.Database, "move:", "move:*", timeProvider: clock, competingDatabase: peer.Database, cancellationToken: TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData("MOVE_PROBE_GARNET_TRANSACTIONAL", true)]
    [InlineData("MOVE_PROBE_GARNET_UNSAFE", false)]
    public async Task Garnet_uses_scripts_only_with_transactional_lua(string endpointVariable, bool transactional)
    {
        var endpoint = Environment.GetEnvironmentVariable(endpointVariable);
        Assert.SkipUnless(endpoint is { Length: > 0 }, $"Set {endpointVariable} to run.");
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint + ",allowAdmin=true");
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var caps = await SideProbe.ProbeAsync(mux.GetDatabase(), "probe:", "probe:*", timeProvider: clock, peerOptions: ConfigurationOptions.Parse(endpoint + ",allowAdmin=true"), cancellationToken: TestContext.Current.CancellationToken);

        caps.Masters.Single().Scripts.Should().BeTrue();
        caps.Scripts.Should().Be(transactional);
        caps.Masters.Single().Transactions.Should().BeTrue();
    }

    [Fact]
    public async Task The_atomicity_probe_observes_both_clients_before_it_takes_a_transport_failure_for_no_answer()
    {
        var primary = new FakePrimary(new DnsEndPoint("redis", 6379));
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var finishPeer = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new FakeSide(primary)
        {
            AtomicProbe = () => Task.FromException<RedisResult>(new RedisTimeoutException(CommandFlags.None, "lost EVAL reply", CommandStatus.Sent)),
        };
        var peerCalled = false;
        var peer = new FakeSide(primary)
        {
            AtomicProbe = () =>
            {
                peerCalled = true;
                return finishPeer.Task;
            },
        };
        var pending = SideProbe.ProbeAsync(source.Database, "move:", "move:*", timeProvider: clock, competingDatabase: peer.Database, cancellationToken: TestContext.Current.CancellationToken);

        peerCalled.Should().BeTrue();
        clock.HasTimers.Should().BeFalse("the peer still runs its script");
        finishPeer.SetException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "peer disconnected", null, CommandStatus.Sent));
        for (var pause = 0; pause < 2; pause++)
        {
            await clock.WhenTimersCreatedAsync(pause);
            clock.Advance(TimeSpan.FromSeconds(1));
        }

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<RedisTimeoutException>();
    }

    [Fact]
    public async Task The_atomicity_probe_reports_an_overlapping_write()
    {
        var primary = new FakePrimary(new DnsEndPoint("redis", 6379));
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var source = new FakeSide(primary) { AtomicProbe = () => Task.FromResult(RedisResult.Create(1)) };
        var peer = new FakeSide(primary) { AtomicProbe = () => Task.FromResult(RedisResult.Create(2)) };
        clock.Advance(TimeSpan.FromSeconds(1));

        var side = await SideProbe.ProbeAsync(source.Database, "move:", "move:*", timeProvider: clock, competingDatabase: peer.Database, cancellationToken: TestContext.Current.CancellationToken);

        side.Scripts.Should().BeFalse();
        side.Notes("src").Should().Contain(note => note.Contains(SideProbe.AtomicOverlap, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Token_probe_names_each_refused_command_and_attempts_cleanup()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var primary = new FakePrimary(new DnsEndPoint("redis", 6379));
        var source = new FakeSide(primary);
        source.KeyCommandFaults["SADD"] = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM SADD");
        source.KeyCommandFaults["PEXPIRE"] = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM PEXPIRE");
        var side = await SideProbe.ProbeAsync(source.Database, "move:", "move:*", timeProvider: clock, cancellationToken: TestContext.Current.CancellationToken);
        side.WatchedTransactions.Should().BeFalse();
        side.Denied.Should().Contain([$"SADD@{primary.EndPoint}", $"PEXPIRE@{primary.EndPoint}"]);
        source.KeyCommands.Should().ContainInOrder("SADD", "PEXPIRE", "DEL");
    }
}
