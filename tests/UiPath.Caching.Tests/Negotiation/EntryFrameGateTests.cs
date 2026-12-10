using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Negotiation;

public class EntryFrameGateTests
{
    [Fact]
    public void With_the_option_off_no_node_advertises_frame1_and_frames_are_never_allowed()
    {
        using var node = Build(enabled: false, mode: FormatNegotiationMode.Force, registerSerializer: true);

        node.GetRequiredService<FormatNegotiation>().Advertisement!.ValueReads.Should().NotContain(NodeAdvertisement.Frame1);
        node.GetRequiredService<IEntryFrameWrites>().Allowed.Should().BeFalse();
    }

    [Fact]
    public void With_the_option_on_and_no_serializer_the_negotiation_is_active()
    {
        using var node = Build();

        var negotiation = node.GetRequiredService<FormatNegotiation>();
        negotiation.IsActive.Should().BeTrue();
        negotiation.Advertisement!.ValueReads.Should().Equal("json", NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame);
        negotiation.Negotiator.Should().NotBeNull();
    }

    [Fact]
    public void A_gate_that_overrides_nothing_allows_no_stamp_no_view_and_no_replay()
    {
        IEntryFrameWrites gate = new BareGate();

        gate.PreciseAllowed.Should().BeFalse();
        gate.StampAllowed.Should().BeTrue();
        gate.StampClock.Should().BeNull();
        gate.ReplayView.Should().Be(ReplayView.None);
        gate.WriteStampNow().Should().Be(0);
        gate.NoteStampNow().Should().Be(0);
        gate.ReadViewAsync(CancellationToken.None).IsCompletedSuccessfully.Should().BeTrue();
        gate.OnView(() => { }).Dispose();
        gate.WithPreciseFrameWrite(precise => precise).Should().BeFalse();
    }

    [Fact]
    public void A_frame_rule_with_the_option_off_advertises_frames_and_the_removal_grace_and_negotiates()
    {
        using var node = Build(enabled: false, frames: new LibraryFrameRule(_ => true, TimeSpan.FromSeconds(30)));

        var negotiation = node.GetRequiredService<FormatNegotiation>();

        negotiation.Advertisement!.ValueReads.Should().Equal("json", NodeAdvertisement.Frame1, NodeAdvertisement.PreciseFrame, NodeAdvertisement.StampFrame, NodeAdvertisement.RemovalStamp(30_000));
        negotiation.Negotiator.Should().NotBeNull();
        negotiation.Store!.StampClock.Should().NotBeNull("the node stamps the writes the rule frames");
    }

    [Fact]
    public void With_neither_the_option_nor_a_frame_rule_a_node_advertises_no_frames()
    {
        using var node = Build(enabled: false);

        node.GetRequiredService<FormatNegotiation>().Advertisement.Should().BeNull();
    }

    [Theory]
    [InlineData(FormatNegotiationMode.Force, false, true, 1)]
    [InlineData(FormatNegotiationMode.Auto, true, true, 1)]
    [InlineData(FormatNegotiationMode.Auto, false, true, 0)]
    [InlineData(FormatNegotiationMode.Force, true, false, 0)]
    public void Writing_frames_on_the_operators_word_logs_the_3_1_warning_once(
        FormatNegotiationMode mode, bool attested, bool enabled, int count)
    {
        var logger = new RecordedLogger();
        using var node = Build(enabled, mode, attested, logger: logger, registerSerializer: !enabled);

        _ = node.GetRequiredService<FormatNegotiation>();
        _ = node.GetRequiredService<IEntryFrameWrites>().Allowed;
        _ = node.GetRequiredService<IEntryFrameWrites>().Allowed;

        var warnings = logger.Records.Where(r => r.Level == LogLevel.Warning && r.Message.Contains("3.1.x", StringComparison.Ordinal)).ToArray();
        warnings.Should().HaveCount(count);
        foreach (var (_, message) in warnings)
        {
            message.Should().Contain("miss").And.Contain("JSON").And.Contain("RawByteSerializerProxy").And.Contain("custom").And.Contain("frame bytes");
        }
    }

    [Fact]
    public void Force_writes_frames_at_once()
    {
        using var node = Build(mode: FormatNegotiationMode.Force);

        node.GetRequiredService<IEntryFrameWrites>().Allowed.Should().BeTrue();
        node.GetRequiredService<FormatNegotiation>().Negotiator.Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void With_no_node_list_the_operator_must_attest(bool attested)
    {
        using var node = Build(attested: attested, connector: false);

        node.GetRequiredService<IEntryFrameWrites>().Allowed.Should().Be(attested);
    }

    [Fact]
    public void Force_with_a_held_write_gate_allows_no_frame() =>
        HeldGate(FormatNegotiationMode.Force, connector: true);

    [Fact]
    public void An_attested_node_without_a_node_list_and_a_held_write_gate_allows_no_frame() =>
        HeldGate(FormatNegotiationMode.Auto, connector: false);

    [Fact]
    public void A_write_gate_that_throws_allows_no_frame()
    {
        var gate = Substitute.For<IFormatWriteGate>();
        gate.Hold().Returns(_ => throw new InvalidOperationException("gate failed"), _ => null);
        using var node = Build(mode: FormatNegotiationMode.Force, gate: gate);
        var writes = node.GetRequiredService<IEntryFrameWrites>();

        writes.Allowed.Should().BeFalse();
        writes.Allowed.Should().BeTrue();
    }

    private static void HeldGate(FormatNegotiationMode mode, bool connector)
    {
        var gate = Substitute.For<IFormatWriteGate>();
        gate.Hold().Returns("key move");
        using var node = Build(mode: mode, attested: true, connector: connector, gate: gate);
        var writes = node.GetRequiredService<IEntryFrameWrites>();

        writes.Allowed.Should().BeFalse();
        gate.Hold().Returns((string?)null);
        writes.Allowed.Should().BeTrue();
    }

    private static ServiceProvider Build(
        bool enabled = true,
        FormatNegotiationMode mode = FormatNegotiationMode.Auto,
        bool attested = false,
        bool connector = true,
        IFormatWriteGate? gate = null,
        RecordedLogger? logger = null,
        bool registerSerializer = false,
        LibraryFrameRule? frames = null)
    {
        var services = new ServiceCollection();
        if (gate is not null)
        {
            services.AddSingleton(gate);
        }
        if (logger is not null)
        {
            var factory = Substitute.For<ILoggerFactory>();
            factory.CreateLogger(Arg.Any<string>()).Returns(logger);
            services.AddSingleton(factory);
        }

        return services
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .AddCaching(
                b =>
                {
                    if (connector)
                    {
                        b.AddRedisConnection(o => o.ConnectionString = "127.0.0.1:1");
                    }
                    b.AddRedis(o =>
                    {
                        o.EntryMetadataEnabled = enabled;
                        o.LibraryFrames = frames;
                        o.FormatNegotiation.Mode = mode;
                        o.FormatNegotiation.AssumeAllNodesCanRead = attested;
                    });
                    if (registerSerializer)
                    {
                        b.AddValueSerializer("fast", [0x10], _ => new PassthroughValueSerializer(0x10));
                    }
                },
                o => o.KeyNamespace = "framegate")
            .BuildServiceProvider();
    }

    private sealed class BareGate : IEntryFrameWrites
    {
        public bool Configured => true;

        public bool Allowed => true;
    }
}
