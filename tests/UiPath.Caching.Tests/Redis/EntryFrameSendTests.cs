using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The form of each send: with the gate closed a frame goes out as its inner bytes and its logical life, and nothing else changes.</summary>
public class EntryFrameSendTests
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(70);
    private static readonly DateTimeOffset Start = new(2026, 11, 29, 10, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(Start);
    private readonly Gate _gate = new();

    public static TheoryData<string, byte[]> Frames => new()
    {
        { "all fields", EntryFrameVectors.FullFrame },
        { "invalid UTF-8", EntryFrameVectors.InvalidUtf8 },
        { "window and JSON", EntryFrame.Write("\"v\""u8, Start.AddSeconds(10), Window, null) },
        { "window and empty inner", EntryFrame.Write([], Start.AddSeconds(10), Window, null) },
    };

    public static TheoryData<string, byte[]> NoFrames
    {
        get
        {
            var data = new TheoryData<string, byte[]> { { "JSON", "{\"a\":1}"u8.ToArray() }, { "format header", [0x10, 1, 2, 3] }, { "empty", [] } };
            foreach (var row in EntryFrameVectors.GrammarCases)
            {
                if (!row.Data.Item3)
                {
                    data.Add(row.Data.Item1, row.Data.Item2);
                }
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(Frames))]
    public void The_send_form_of_a_frame_is_its_inner_bytes_and_its_life_less_the_window(string name, byte[] stored)
    {
        _ = name;
        var cache = Cache();
        EntryFrame.TryRead(stored, out var frame).Should().BeTrue();
        _gate.Open = false;
        var deadline = Start.AddSeconds(70);

        var (bytes, life) = cache.SendForm(stored, Life);
        var (untilBytes, until) = cache.SendFormUntil(stored, deadline);

        ((byte[])bytes!).Should().Equal(frame.Inner.ToArray());
        ((byte[])untilBytes!).Should().Equal(frame.Inner.ToArray());
        life.Should().Be(Life - frame.Window);
        until.Should().Be(deadline - frame.Window);
    }

    [Fact]
    public void A_frame_without_a_window_keeps_its_life()
    {
        var cache = Cache();
        var stored = EntryFrame.Write("\"v\""u8, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null));
        _gate.Open = false;

        var (bytes, life) = cache.SendForm(stored, Life);

        ((byte[])bytes!).Should().Equal("\"v\""u8.ToArray());
        life.Should().Be(Life);
    }

    [Theory]
    [MemberData(nameof(NoFrames))]
    public void Bytes_that_are_no_frame_pass_through(string name, byte[] stored)
    {
        _ = name;
        var cache = Cache();
        _gate.Open = false;

        var (bytes, life) = cache.SendForm(stored, Life);
        var left = cache.SendFormLeft(stored, Start.AddSeconds(10), default);

        ((byte[])bytes!).Should().Equal(stored);
        life.Should().Be(Life);
        left.Should().NotBeNull();
        ((byte[])left!.Value.Bytes!).Should().Equal(stored);
        left.Value.Ttl.Should().Be(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public void With_the_gate_open_the_pair_passes_through_and_nothing_is_allocated()
    {
        var cache = Cache();
        RedisValue stored = EntryFrame.Write("\"v\""u8, Start.AddSeconds(10), Window, null);
        _ = cache.SendForm(stored, Life);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var (bytes, life) = cache.SendForm(stored, Life);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        bytes.Should().Be(stored);
        life.Should().Be(Life);
        allocated.Should().Be(0);
    }

    [Fact]
    public void Plain_bytes_that_pass_the_whole_grammar_are_stripped_as_a_reader_reads_them()
    {
        // The documented limit: a headerless value that passes the frame grammar is read as a frame by every node of this build, so the strip sends what they read.
        var cache = Cache();
        var plain = EntryFrameVectors.WithInner((byte)'x');
        EntryFrame.TryRead(plain, out var asRead).Should().BeTrue();
        _gate.Open = false;

        var (bytes, _) = cache.SendForm(plain, Life);

        ((byte[])bytes!).Should().Equal(asRead.Inner.ToArray());
    }

    [Fact]
    public void The_anchored_send_adds_the_window_only_to_a_positive_remainder()
    {
        var cache = Cache();
        var until = Start.AddSeconds(10);
        var anchor = WriteAnchor.Capture(_clock, TimeSpan.FromSeconds(10), out _);
        RedisValue stored = EntryFrame.Write("\"v\""u8, until, Window, null);

        _clock.Advance(TimeSpan.FromSeconds(1));
        _clock.StepUtc(TimeSpan.FromSeconds(-10));
        var stepped = cache.SendFormLeft(stored, until, anchor);
        _clock.Advance(TimeSpan.FromSeconds(9));
        var ended = cache.SendFormLeft(stored, until, anchor);

        stepped!.Value.Ttl.Should().Be(TimeSpan.FromSeconds(9) + Window, "a step back after the capture adds nothing");
        ended.Should().BeNull("the anchored life ended, whatever the UTC clock says");
    }

    [Fact]
    public void A_value_that_starts_with_a_reserved_byte_is_framed_never()
    {
        var cache = Cache();
        var spec = new FrameSpec(Window, null);
        RedisValue reserved = new byte[] { 0x0E, 7, 1 };

        var (stored, lifetime) = cache.Framed(reserved, Life, spec);
        var (forever, never) = cache.Framed(Encoding.UTF8.GetBytes("\"v\""), TimeSpan.MaxValue, spec);

        stored.Should().Be(reserved);
        lifetime.Should().Be(Life);
        ((byte[])forever!).Should().Equal(Encoding.UTF8.GetBytes("\"v\""));
        never.Should().Be(TimeSpan.MaxValue);
    }

    [Fact]
    public void A_deadline_spec_frames_the_deadline_and_sends_the_logical_life()
    {
        var cache = Cache();
        var validators = EntryValidators.From("\"e\"", null);
        var spec = new FrameSpec(TimeSpan.Zero, null) { Deadline = true };
        var withETag = new FrameSpec(TimeSpan.Zero, validators) { ETagLength = EntryFrame.MeasureETag(validators!.ETag, out _), Deadline = true };
        var neverWithWindow = new FrameSpec(Window, null) { Deadline = true };
        var until = Start.AddSeconds(10);

        var (relative, life) = cache.Framed("\"v\""u8.ToArray(), Life, spec);
        var (absolute, deadline) = cache.FramedUntil("\"v\""u8.ToArray(), until, spec);
        var (tagged, _) = cache.Framed("\"v\""u8.ToArray(), Life, withETag);
        var (never, forever) = cache.Framed("\"v\""u8.ToArray(), TimeSpan.MaxValue, neverWithWindow);

        ((byte[])relative!)[..3].Should().Equal(0x0E, 0x01, 0x10);
        EntryFrame.TryRead((byte[])relative!, out var frame).Should().BeTrue();
        frame.Expiration.Should().Be(Start + Life);
        life.Should().Be(Life);
        EntryFrame.TryRead((byte[])absolute!, out var untilFrame).Should().BeTrue();
        untilFrame.Expiration.Should().Be(until);
        deadline.Should().Be(until);
        ((byte[])tagged!)[2].Should().Be(0x14);
        ((byte[])never!)[..3].Should().Equal(0x0E, 0x01, 0x10);
        EntryFrame.TryRead((byte[])never!, out var neverFrame).Should().BeTrue();
        neverFrame.Expiration.Should().Be(DateTimeOffset.MaxValue);
        forever.Should().Be(TimeSpan.MaxValue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void The_send_form_of_a_deadline_frame_keeps_its_life(bool open)
    {
        var cache = Cache();
        var until = Start.AddSeconds(10);
        RedisValue stored = EntryFrame.WriteDeadline("\"v\""u8, until, null, 0);
        _gate.Open = open;
        var expected = open ? (byte[])stored! : "\"v\""u8.ToArray();

        var (bytes, life) = cache.SendForm(stored, Life);
        var (untilBytes, deadline) = cache.SendFormUntil(stored, until);
        var left = cache.SendFormLeft(stored, until, default);

        ((byte[])bytes!).Should().Equal(expected);
        life.Should().Be(Life);
        ((byte[])untilBytes!).Should().Equal(expected);
        deadline.Should().Be(until);
        ((byte[])left!.Value.Bytes!).Should().Equal(expected);
        left.Value.Ttl.Should().Be(TimeSpan.FromSeconds(10));
    }

    private RedisCache Cache()
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(7, 4));
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions { EntryMetadataEnabled = true },
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            _clock,
            NullLogger<RedisCache>.Instance)
        {
            FrameWrites = _gate,
        };
    }

    private sealed class Gate : IEntryFrameWrites
    {
        public bool Open { get; set; } = true;

        public bool Configured => true;

        public bool Allowed => Open;
    }
}
