using System.Buffers;
using UiPath.Caching.MessagePack;

namespace UiPath.Caching.Tests.MessagePack;

/// <summary>Bytes written by MessagePack 3.1.12, which an instance on an earlier build may have left in Redis.</summary>
public class MessagePackWireCompatibilityTests
{
    private const string PlainFromV3 =
            "DE0011A44E616D65AA6E61C3AF766520E29C93A5436F756E74FBA55469636B73CF7FFFFFFFFFFFFFFFA5526174696FCB3FB999999999999AA55072696365A531322E3530A24F6EC3A45768"
            + "656ED7FFA1A5D600695735A5A64F666673657492D6FF695735A578A45370616ECF0000000C92A69C00A24964D92430623764366634342D346165312D346233382D613665332D3066316632"
            + "61306632633131A54C6576656C07A3526177C4030001FFA74E756D626572739301CCC8CE00011170A54974656D739282A454657874C0A3426967FF82A454657874A178A3426967CF000001"
            + "0000000000A34D617082A16101A16202A74D697373696E67C0A44C696E6BB968747470733A2F2F6578616D706C652E636F6D2F613F623D31";

    private const string CompressedFromV3 =
            "92C70362CD0BBBC60000003191DC01F4A5726F772D300600113106001132060011330600113406000F1E00FFFFFFFFFFFFFFFFFFFFFF8850726F772D34";

    private readonly MessagePackValueSerializer _serializer = new(new MessagePackValueSerializerOptions());

    public enum Level
    {
        Low,
        High = 7,
    }

    [Fact]
    public void A_plain_value_written_by_version_3_reads_back_and_is_written_as_the_same_bytes()
    {
        var expected = Sample.Create();
        var target = new ArrayBufferWriter<byte>();

        var read = _serializer.Deserialize<Sample>(MessagePackFormats.Value, new ReadOnlySequence<byte>(Convert.FromHexString(PlainFromV3)));
        var id = _serializer.Serialize(expected, target);

        read.Should().BeEquivalentTo(expected);
        id.Should().Be(MessagePackFormats.Value);
        Convert.ToHexString(target.WrittenSpan).Should().Be(PlainFromV3);
    }

    [Fact]
    public void A_compressed_value_written_by_version_3_reads_back()
    {
        var read = _serializer.Deserialize<List<string>>(MessagePackFormats.ValueLz4, new ReadOnlySequence<byte>(Convert.FromHexString(CompressedFromV3)));

        read.Should().Equal(Enumerable.Range(0, 500).Select(i => $"row-{i % 5}"));
    }

    public sealed class Sample
    {
        public string? Name { get; set; }

        public int Count { get; set; }

        public long Ticks { get; set; }

        public double Ratio { get; set; }

        public decimal Price { get; set; }

        public bool On { get; set; }

        public DateTime When { get; set; }

        public DateTimeOffset Offset { get; set; }

        public TimeSpan Span { get; set; }

        public Guid Id { get; set; }

        public Level Level { get; set; }

        public byte[]? Raw { get; set; }

        public int[]? Numbers { get; set; }

        public List<Inner>? Items { get; set; }

        public Dictionary<string, int>? Map { get; set; }

        public int? Missing { get; set; }

        public Uri? Link { get; set; }

        public static Sample Create() => new()
        {
            Name = "na\u00EFve \u2713",
            Count = -5,
            Ticks = long.MaxValue,
            Ratio = 0.1,
            Price = 12.50m,
            On = true,
            When = new DateTime(2026, 1, 2, 3, 4, 5, 678, DateTimeKind.Utc),
            Offset = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)),
            Span = TimeSpan.FromMinutes(90),
            Id = new Guid("0b7d6f44-4ae1-4b38-a6e3-0f1f2a0f2c11"),
            Level = Level.High,
            Raw = [0, 1, 255],
            Numbers = [1, 200, 70000],
            Items = [new Inner { Text = null, Big = -1 }, new Inner { Text = "x", Big = 1L << 40 }],
            Map = new() { ["a"] = 1, ["b"] = 2 },
            Link = new Uri("https://example.com/a?b=1"),
        };
    }

    public sealed class Inner
    {
        public string? Text { get; set; }

        public long Big { get; set; }
    }
}
