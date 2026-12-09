using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Negotiation;

/// <summary>The offset sample comes from the server milliseconds the node list scripts return: no command of its own, and none when the scripts are refused.</summary>
public class WriteStampSampleTests
{
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 10, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(Start);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_write_and_a_read_each_take_a_sample_from_the_server_milliseconds_they_return()
    {
        var server = new FakeNodeListServer { NowMs = Start.ToUnixTimeMilliseconds() + 300 };
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var sut = new NodeListStore(server.Connector, "ads") { StampClock = stamps };
        stamps.Usable.Should().BeFalse();

        await sut.WriteAsync("me", Advertisement(), Ct);

        stamps.OffsetMilliseconds.Should().Be(300);
        stamps.Usable.Should().BeTrue();

        server.NowMs = Start.ToUnixTimeMilliseconds() - 4_000;
        await sut.ReadAsync(Ct);

        stamps.OffsetMilliseconds.Should().Be(-4_000);
        stamps.Usable.Should().BeFalse("the offset is above the cut");
    }

    [Fact]
    public async Task No_command_is_sent_for_the_sample_and_none_is_taken_when_the_scripts_are_refused()
    {
        var server = new FakeNodeListServer { NowMs = Start.ToUnixTimeMilliseconds() };
        var stamps = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var sut = new NodeListStore(server.Connector, "ads") { StampClock = stamps };
        await sut.WriteAsync("me", Advertisement(), Ct);
        await sut.ReadAsync(Ct);

        await server.Database.DidNotReceive().ExecuteAsync("TIME", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>());

        var refused = new FakeNodeListServer(scripts: false) { NowMs = Start.ToUnixTimeMilliseconds() };
        var other = new WriteStampClock(_clock, TimeSpan.FromMinutes(5));
        var store = new NodeListStore(refused.Connector, "ads") { StampClock = other };
        await store.WriteAsync("me", Advertisement(), Ct);
        await store.ReadAsync(Ct);

        other.OffsetMilliseconds.Should().BeNull("TIME on a cluster may reach another primary, so the sample is not taken");
        other.Usable.Should().BeFalse();
        other.ScriptsRefused.Should().BeTrue("the clock knows why it has no sample, so the node can say so");
        stamps.ScriptsRefused.Should().BeFalse();
    }

    [Fact]
    public async Task The_production_wiring_hands_the_sample_of_the_tick_to_the_gate_so_a_node_stamps_after_one_tick()
    {
        var server = new FakeNodeListServer { NowMs = Start.ToUnixTimeMilliseconds() + 200 };
        var redis = new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, FormatNegotiation = { UpgradeHold = TimeSpan.Zero, AssumeAllNodesCanRead = true } };
        var registry = ValueSerializerRegistry.Empty;
        var services = new ServiceCollection()
            .AddSingleton(Options.Create(redis))
            .AddSingleton(Options.Create(new CacheOptions { KeyNamespace = "t", BroadcastEnabled = false }))
            .AddSingleton(server.Connector)
            .AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance)
            .AddSingleton<ICachingTelemetryProvider>(NullTelemetryProvider.Instance)
            .AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ISerializerProxy<byte[]>>(new SystemJsonByteSerializerProxy())
            .AddSingleton(registry)
            .AddSingleton<ICachePolicyFactory>(_ => new DefaultCachePolicyFactory(null, null, valueSerializers: registry))
            .BuildServiceProvider();
        var negotiation = FormatNegotiation.Create(services);
        var writes = negotiation.FrameWrites(redis);
        writes.WriteStampNow().Should().Be(0, "no tick has taken a sample yet");

        await new FormatNegotiationService(negotiation).TickAsync(Ct);

        negotiation.Store!.StampClock.Should().NotBeNull("the option wires a clock into the gate and the store");
        negotiation.Store.StampClock!.OffsetMilliseconds.Should().Be(200);
        writes.WriteStampNow().Should().Be(Start.ToUnixTimeMilliseconds(), "the stamp is the local clock reading");
    }

    private static NodeAdvertisement Advertisement() => new("3.2.0", "me", ["json"], new Dictionary<string, IReadOnlyList<string>>());
}
