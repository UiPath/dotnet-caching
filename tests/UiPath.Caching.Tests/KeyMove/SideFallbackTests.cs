using System.Net;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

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
        src.MoveScriptsOn(source.Database).UsesScripts.Should().BeFalse();
        dst.MoveScriptsOn(destination.Database).UsesScripts.Should().BeTrue();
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
        var caps = await SideProbe.ProbeAsync(mux.GetDatabase(), "probe:", "probe:*", timeProvider: clock, cancellationToken: TestContext.Current.CancellationToken);

        caps.Masters.Single().Scripts.Should().BeTrue();
        caps.Scripts.Should().Be(transactional);
        caps.Masters.Single().Transactions.Should().BeTrue();
    }
}
