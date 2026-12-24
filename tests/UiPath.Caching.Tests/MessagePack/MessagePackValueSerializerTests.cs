using System.Buffers;
using System.Text.Json;
using MessagePack;
using SerializerFoundation;
using UiPath.Caching.MessagePack;

namespace UiPath.Caching.Tests.MessagePack;

public partial class MessagePackValueSerializerTests
{
    private readonly MessagePackValueSerializer _serializer = new(new MessagePackValueSerializerOptions());

    [Fact]
    public void Round_trips_a_contractless_type()
    {
        var value = Plain.Sample();

        var (id, bytes) = Write(value);

        id.Should().Be(MessagePackFormats.Value);
        Read<Plain>(id, bytes).Should().BeEquivalentTo(value);
    }

    [Fact]
    public void Round_trips_an_int_key_type()
    {
        var value = new Keyed { Name = "n", Count = 7 };

        var (id, bytes) = Write(value);

        Read<Keyed>(id, bytes).Should().BeEquivalentTo(value);
    }

    [Fact]
    public void Null_and_empty_collections_round_trip_with_non_empty_payload()
    {
        var (nullId, nullBytes) = Write<Plain?>(null);
        var (listId, listBytes) = Write(new List<string>());
        var (mapId, mapBytes) = Write(new Dictionary<string, int>());

        nullBytes.Should().NotBeEmpty();
        listBytes.Should().NotBeEmpty();
        mapBytes.Should().NotBeEmpty();
        Read<Plain>(nullId, nullBytes).Should().BeNull();
        Read<List<string>>(listId, listBytes).Should().BeEmpty();
        Read<Dictionary<string, int>>(mapId, mapBytes).Should().BeEmpty();
    }

    [Fact]
    public void Byte_array_round_trips()
    {
        byte[] value = [0x02, 0, 1, 255];

        var (id, bytes) = Write(value);

        Read<byte[]>(id, bytes).Should().Equal(value);
    }

    [Fact]
    public void Value_is_smaller_than_json()
    {
        var value = Plain.Sample();

        var (_, bytes) = Write(value);

        bytes.Length.Should().BeLessThan((int)(JsonSerializer.SerializeToUtf8Bytes(value).Length * 0.7));
    }

    [Fact]
    public void Deeply_nested_data_is_rejected()
    {
        var nested = new ArrayBufferWriter<byte>();
        var writer = new BufferWriterWriteBuffer(nested);
        for (var i = 0; i < 1000; i++)
        {
            writer.WriteArrayHeader(1);
        }

        writer.WriteInt32(1);
        writer.Dispose();

        var act = () => Read<object>(MessagePackFormats.Value, nested.WrittenMemory.ToArray());

        act.Should().Throw<MessagePackSerializationException>();
    }

    [Fact]
    public void Default_options_treat_the_data_as_untrusted()
    {
        _serializer.Options.Resolver.HashFloodingResistant.Should().BeTrue();
        _serializer.Options.MaxDepth.Should().Be(500);
    }

    [Fact]
    public void Settings_on_the_supplied_options_are_kept()
    {
        var resolver = new MessagePackFormatterResolver(MessagePackFormatterFactory.Default) { HashFloodingResistant = false };
        var serializer = new MessagePackValueSerializer(new MessagePackValueSerializerOptions
        {
            SerializerOptions = new MessagePackSerializerOptions(resolver) { MaxDepth = 10 },
        });

        serializer.Options.Resolver.Should().BeSameAs(resolver);
        serializer.Options.MaxDepth.Should().Be(10);
    }

    [Fact]
    public void Collections_keyed_by_types_without_a_resistant_comparer_round_trip()
    {
        var spans = new Dictionary<TimeSpan, int> { [TimeSpan.FromSeconds(3)] = 1 };
        var decimals = new Dictionary<decimal, int> { [1.5m] = 2 };
        var tuples = new HashSet<(int, int)> { (1, 2) };

        Round(_serializer, spans).Should().Equal(spans);
        Round(_serializer, decimals).Should().Equal(decimals);
        Round(_serializer, tuples).Should().BeEquivalentTo(tuples);
    }

    [Fact]
    public void A_null_in_a_member_that_is_not_nullable_is_refused_on_write_and_on_read()
    {
        var (id, stored) = Write(new Dictionary<string, string?> { ["Name"] = null });

        var write = () => Write(new Strict { Name = null! });
        var read = () => Read<Strict>(id, stored);

        write.Should().Throw<MessagePackSerializationException>().WithMessage("*Name*");
        read.Should().Throw<MessagePackSerializationException>().WithMessage("*Name*");
    }

    [Fact]
    public void A_required_member_the_stored_value_lacks_is_refused_and_an_optional_one_is_not()
    {
        var (id, stored) = Write(new Dictionary<string, int>());

        var required = () => Read<Needs>(id, stored);

        required.Should().Throw<MessagePackSerializationException>().WithMessage("*Name*");
        Read<Strict>(id, stored)!.Name.Should().BeEmpty();
    }

    [Fact]
    public void Supplied_options_can_turn_the_null_and_required_checks_off()
    {
        var serializer = new MessagePackValueSerializer(new MessagePackValueSerializerOptions
        {
            SerializerOptions = new MessagePackSerializerOptions(new MessagePackFormatterResolver(MessagePackFormatterFactory.Default.WithContractless())
            {
                ValidateNullableAnnotations = false,
                ValidateRequiredMembers = false,
            }),
        });
        var (id, stored) = Write(new Dictionary<string, int>());

        Round(serializer, new Strict { Name = null! })!.Name.Should().BeNull();
        serializer.Deserialize<Needs>(id, new ReadOnlySequence<byte>(stored)).Should().NotBeNull();
    }

    [Fact]
    public void Compression_set_on_the_supplied_options_is_overridden()
    {
        var serializer = new MessagePackValueSerializer(new MessagePackValueSerializerOptions
        {
            CompressionThresholdBytes = int.MaxValue,
            SerializerOptions = MessagePackSerializerOptions.Default.WithLz4BlockArray(),
        });
        var target = new ArrayBufferWriter<byte>();

        var id = serializer.Serialize(new string('a', 10_000), target);

        id.Should().Be(MessagePackFormats.Value);
        serializer.Options.MessageProcessor.Should().BeNull();
        target.WrittenCount.Should().BeGreaterThan(10_000);
    }

    [Fact]
    public void Wrong_id_payloads_are_rejected()
    {
        var big = new string('a', 10_000);
        var compressed = new ArrayBufferWriter<byte>();
        var compressedId = _serializer.Serialize(big, compressed);
        var (plainId, plainBytes) = Write("small");

        compressedId.Should().Be(MessagePackFormats.ValueLz4);
        plainId.Should().Be(MessagePackFormats.Value);
        var asPlain = () => Read<string>(MessagePackFormats.Value, compressed.WrittenMemory.ToArray());
        var asCompressed = () => Read<string>(MessagePackFormats.ValueLz4, plainBytes);
        asPlain.Should().Throw<MessagePackSerializationException>();
        asCompressed.Should().Throw<InvalidDataException>();
    }

    [Fact]
    public void A_plain_value_that_starts_with_the_compression_extension_is_stored_as_plain()
    {
        var options = new MessagePackSerializerOptions(MessagePackFormatterFactory.Combine(new LookalikeFormatterFactory(), MessagePackFormatterFactory.Default));
        var serializer = new MessagePackValueSerializer(new MessagePackValueSerializerOptions { SerializerOptions = options });
        var target = new ArrayBufferWriter<byte>();

        var id = serializer.Serialize(new Lookalike(), target);

        id.Should().Be(MessagePackFormats.Value);
        target.WrittenSpan[..2].ToArray().Should().Equal(0x92, 0xD4);
        serializer.Deserialize<Lookalike>(id, new ReadOnlySequence<byte>(target.WrittenMemory.ToArray())).Should().NotBeNull();
    }

    [Fact]
    public void Large_value_round_trips()
    {
        var value = new Plain { Name = new string('x', 200 * 1024), Numbers = [1, 2, 3] };

        var (id, bytes) = Write(value);

        Read<Plain>(id, bytes).Should().BeEquivalentTo(value);
    }

    [Fact]
    public void An_id_it_does_not_own_throws()
    {
        var (_, bytes) = Write(Plain.Sample());

        var act = () => Read<Plain>(0x10, bytes);

        act.Should().Throw<InvalidOperationException>();
    }

    private static T? Round<T>(MessagePackValueSerializer serializer, T value)
    {
        var target = new ArrayBufferWriter<byte>();
        var id = serializer.Serialize(value, target);
        return serializer.Deserialize<T>(id, new ReadOnlySequence<byte>(target.WrittenMemory));
    }

    private (int Id, byte[] Bytes) Write<T>(T value)
    {
        var target = new ArrayBufferWriter<byte>();
        var id = _serializer.Serialize(value, target);
        return (id, target.WrittenMemory.ToArray());
    }

    private T? Read<T>(int id, byte[] bytes) => _serializer.Deserialize<T>(id, new ReadOnlySequence<byte>(bytes));

    public sealed class Plain
    {
        public string? Name { get; set; }

        public int[]? Numbers { get; set; }

        public double[]? Measures { get; set; }

        public DateTime When { get; set; }

        public Guid Id { get; set; }

        public static Plain Sample() => new()
        {
            Name = "a medium sized object",
            Numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            Measures = [.. Enumerable.Range(0, 10).Select(i => Math.PI * (i + 1) / 7)],
            When = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc),
            Id = Guid.NewGuid(),
        };
    }

#pragma warning disable S2094 // A member-less type is the point: the formatter, not the type, carries the data.
    public sealed class Lookalike
    {
    }
#pragma warning restore S2094

    public sealed class Strict
    {
        public string Name { get; set; } = string.Empty;
    }

    public sealed class Needs
    {
        public required string Name { get; set; }
    }

    [MessagePackObject]
    public sealed class Keyed
    {
        [Key(0)]
        public string? Name { get; set; }

        [Key(1)]
        public int Count { get; set; }
    }

    public sealed partial class LookalikeFormatterFactory : MessagePackFormatterFactory
    {
        public override object? CreateFormatter<TWriteBuffer, TReadBuffer>(Type type) =>
            type == typeof(Lookalike) ? new LookalikeFormatter<TWriteBuffer, TReadBuffer>() : null;
    }

    public sealed partial class LookalikeFormatter<TWriteBuffer, TReadBuffer> : IMessagePackFormatter<TWriteBuffer, TReadBuffer, Lookalike?>
    {
        public void Initialize(MessagePackFormatterResolver resolver)
        {
            // It reads and writes its own tokens only.
        }

        public void Serialize(ref TWriteBuffer buffer, ref SerializeState state, Lookalike? value)
        {
            buffer.WriteArrayHeader(2);
            buffer.WriteExtHeader(98, 1);
            buffer.WriteRaw([0x05]);
            buffer.WriteNil();
        }

        public void Deserialize(ref TReadBuffer buffer, ref DeserializeState state, ref Lookalike? value)
        {
            buffer.Skip();
            value = new Lookalike();
        }
    }
}
