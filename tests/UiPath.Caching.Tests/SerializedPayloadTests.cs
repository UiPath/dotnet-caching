using System.Runtime.InteropServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using UiPath.Caching.Tests.Fakes;
using Xunit.Sdk;

namespace UiPath.Caching.Tests;

[Collection(WriterPoolCollection.Name)]
public class SerializedPayloadTests
{
    // The payload size up to which the writer copies the bytes out of its rented array.
    private const int CopyLimit = 16 * 1024;

    public static IEnumerable<TheoryDataRow<object?>> Values() =>
    [
        new(null),
        new(42),
        new("text with \"quotes\" and <html> & ünïcödé"),
        new(new byte[] { 1, 2, 3 }),
        new(new Poco { Name = "p", Count = 3, Tags = ["a", "b"] }),
        new(new Poco[] { new() { Name = "x" }, new() { Name = "y" } }),
        new(new string('x', 100_000)),
    ];

    [Theory]
    [MemberData(nameof(Values))]
    public void The_payload_holds_the_bytes_Serialize_writes(object? value)
    {
        var sut = new SystemJsonByteSerializerProxy();

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Theory]
    [MemberData(nameof(Values))]
    public void Custom_options_shape_the_payload_as_they_shape_Serialize(object? value)
    {
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = true,
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        };
        var sut = new SystemJsonByteSerializerProxy(options);

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public void A_value_declared_as_its_base_type_is_written_with_its_runtime_contract()
    {
        var sut = new SystemJsonByteSerializerProxy();
        Poco value = new DerivedPoco { Name = "d", Extra = "kept" };

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
        System.Text.Encoding.UTF8.GetString(payload.Memory.Span).Should().Contain("kept");
    }

    [Fact]
    public void A_value_type_is_written_as_Serialize_writes_it()
    {
        var sut = new SystemJsonByteSerializerProxy();
        int? value = 7;

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public void Null_is_written_as_Serialize_writes_it_even_when_a_converter_handles_null()
    {
        var options = new JsonSerializerOptions();
        options.Converters.Add(new NullHandlingConverter());
        var sut = new SystemJsonByteSerializerProxy(options);
        Nested? value = null;

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public void A_converter_registered_for_object_sees_every_value_as_it_does_through_Serialize()
    {
        var options = new JsonSerializerOptions();
        options.Converters.Add(new WrappingObjectConverter());
        var sut = new SystemJsonByteSerializerProxy(options);
        var value = new Poco { Name = "p" };

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
        System.Text.Encoding.UTF8.GetString(payload.Memory.Span).Should().StartWith("{\"wrapped\":");
    }

    [Fact]
    public void A_nullable_value_is_written_with_its_underlying_contract()
    {
        var options = new JsonSerializerOptions();
        options.Converters.Add(new NullableIntConverter());
        var sut = new SystemJsonByteSerializerProxy(options);
        int? value = 5;

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public void A_subclass_that_overrides_Serialize_keeps_its_own_bytes()
    {
        var sut = new PrefixingSerializer();

        using var payload = SerializedPayload.Serialize(sut, "v");

        payload.Memory.ToArray().Should().Equal(sut.Serialize("v"));
    }

    [Fact]
    public void A_subclass_that_adds_its_own_overloads_still_serializes()
    {
        var sut = new OverloadingSerializer();

        using var payload = SerializedPayload.Serialize(sut, "v");

        payload.Memory.ToArray().Should().Equal(sut.Serialize("v"));
    }

    [Fact]
    public void A_converter_writing_invalid_json_gets_the_same_result_as_through_Serialize()
    {
        var options = new JsonSerializerOptions();
        options.Converters.Add(new TwoValuesConverter());
        var sut = new SystemJsonByteSerializerProxy(options);
        var value = new Nested { Value = "x" };

        var viaSerialize = Outcome(() => sut.Serialize(value)!);
        var viaPayload = Outcome(() =>
        {
            using var payload = SerializedPayload.Serialize(sut, value);
            return payload.Memory.ToArray();
        });

        viaPayload.Should().Be(viaSerialize);
    }

    [Fact]
    public void A_small_payload_has_its_own_exact_array_and_holds_nothing_rented()
    {
        using var pool = new RecordingPool();
        var sut = new SystemJsonByteSerializerProxy();
        var value = new Poco { Name = new string('n', 400), Count = 3, Tags = ["a", "b"] };

        using var payload = SerializedPayload.Serialize(sut, value);

        MemoryMarshal.TryGetArray(payload.Memory, out var segment).Should().BeTrue();
        segment.Array!.Length.Should().Be(payload.Memory.Length);
        pool.RentedByThisThread.Should().NotContain(segment.Array);
        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public async Task A_burst_of_small_payloads_held_at_once_rents_a_fixed_number_of_arrays()
    {
        using var pool = new RecordingPool();
        var sut = new SystemJsonByteSerializerProxy();
        var value = new Poco { Name = new string('n', 400), Count = 3, Tags = ["a", "b"] };

        // A fresh thread starts with no cached writer: its first payload rents 256 bytes and grows once, and the rest reuse that array.
        var rented = await Task.Factory.StartNew(
            () =>
            {
                var held = Enumerable.Range(0, 3_000).Select(_ => SerializedPayload.Serialize(sut, value)).ToArray();
                var count = pool.RentedByThisThread.Count;
                foreach (var payload in held)
                {
                    payload.Dispose();
                }
                return count;
            },
            TestContext.Current.CancellationToken,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);

        rented.Should().BeLessThanOrEqualTo(2);
    }

    [Fact]
    public async Task A_small_payload_returns_a_buffer_over_64_KB_to_the_pool()
    {
        // A pool may hand out more than asked; this one rents at least 128 KB, so the writer's buffer is over its 64 KB keep limit.
        using var pool = new RecordingPool(minimumRent: 128 * 1024);
        var sut = new SystemJsonByteSerializerProxy();
        var value = new Poco { Name = new string('n', 400), Count = 3, Tags = ["a", "b"] };
        var expected = sut.Serialize(value);

        // A fresh thread starts with no cached writer, so each write below rents only if the previous one gave its buffer back.
        var (payloads, rented) = await Task.Factory.StartNew(
            () =>
            {
                var written = new List<byte[]>();
                for (var i = 0; i < 2; i++)
                {
                    using var payload = SerializedPayload.Serialize(sut, value);
                    MemoryMarshal.TryGetArray(payload.Memory, out var segment).Should().BeTrue();
                    segment.Array!.Length.Should().Be(payload.Memory.Length);
                    written.Add(segment.Array);
                }
                return (written, pool.RentedByThisThread.ToList());
            },
            TestContext.Current.CancellationToken,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);

        payloads.Should().AllSatisfy(p => p.Should().Equal(expected));
        rented.Should().HaveCount(2, "each write rents afresh when the writer kept no buffer")
            .And.AllSatisfy(a => a.Length.Should().BeGreaterThan(64 * 1024));
        pool.Returned.Should().Contain(rented);
        payloads.Should().NotContain(p => rented.Contains(p));
    }

    [Fact]
    public async Task A_large_payload_keeps_its_rented_array_until_disposed()
    {
        using var pool = new RecordingPool();
        var sut = new SystemJsonByteSerializerProxy();
        var value = new string('x', 20_000);

        // A fresh thread starts with no cached writer. A writer that kept a buffer of an earlier payload would rent nothing here.
        await Task.Factory.StartNew(
            () =>
            {
                var payload = SerializedPayload.Serialize(sut, value);
                MemoryMarshal.TryGetArray(payload.Memory, out var segment).Should().BeTrue();
                pool.RentedByThisThread.Should().Contain(segment.Array!);
                pool.Returned.Should().NotContain(segment.Array!);

                payload.Dispose();

                pool.Returned.Should().Contain(segment.Array!);
            },
            TestContext.Current.CancellationToken,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
    }

    [Theory]
    [InlineData(100)]
    [InlineData(CopyLimit - 2)]
    [InlineData(CopyLimit - 1)]
    [InlineData(100_000)]
    public void Room_before_a_payload_leaves_its_bytes_and_the_kind_of_its_array_as_they_are(int length)
    {
        using var pool = new RecordingPool();
        var value = new string('x', length);
        using var plain = PooledJsonWriter.Serialize(value, null);
        var rented = plain.Memory.Length > CopyLimit;

        var roomy = PooledJsonWriter.Serialize(value, null, headRoom: 11);

        plain.HeadRoom.Should().Be(0);
        roomy.HeadRoom.Should().Be(11);
        roomy.Memory.Span.SequenceEqual(plain.Memory.Span).Should().BeTrue();
        roomy.Memory.Span.SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(value)).Should().BeTrue();
        MemoryMarshal.TryGetArray(roomy.Memory, out var segment).Should().BeTrue();
        segment.Offset.Should().Be(11);
        if (rented)
        {
            pool.RentedByThisThread.Should().Contain(segment.Array!);
        }
        else
        {
            segment.Array!.Length.Should().Be(11 + roomy.Memory.Length);
            pool.RentedByThisThread.Should().NotContain(segment.Array);
        }

        pool.Returned.Should().NotContain(segment.Array!);
        roomy.Dispose();

        pool.Returned.Count(returned => ReferenceEquals(returned, segment.Array)).Should().Be(rented ? 1 : 0);
    }

    [Fact]
    public void A_payload_written_after_one_with_room_starts_at_the_start_of_its_array()
    {
        var value = new string('x', 300);
        using var roomy = PooledJsonWriter.Serialize(value, null, headRoom: 11);

        using var plain = PooledJsonWriter.Serialize(value, null);

        MemoryMarshal.TryGetArray(plain.Memory, out var segment).Should().BeTrue();
        segment.Offset.Should().Be(0);
        segment.Array!.Length.Should().Be(plain.Memory.Length);
        plain.Memory.Span.SequenceEqual(roomy.Memory.Span).Should().BeTrue();
    }

    [Fact]
    public void Memory_a_serializer_lends_has_no_room_whatever_lies_before_it()
    {
        var bytes = new byte[40];

        using var lent = SerializedPayload.Serialize(new RawByteSerializerProxy(), new ReadOnlyMemory<byte>(bytes, 32, 8), headRoom: 11);
        using var kept = new SerializedPayload(new ReadOnlyMemory<byte>(bytes, 32, 8));

        lent.HeadRoom.Should().Be(0);
        kept.HeadRoom.Should().Be(0);
        default(SerializedPayload).HeadRoom.Should().Be(0);
    }

    [Fact]
    public void The_built_in_serializer_keeps_the_room_it_is_asked_for()
    {
        var sut = new SystemJsonByteSerializerProxy();

        using var payload = SerializedPayload.Serialize(sut, "s", headRoom: 11);

        payload.HeadRoom.Should().Be(11);
        payload.Memory.ToArray().Should().Equal(sut.Serialize("s"));
    }

    [Fact]
    public void A_nested_serialization_does_not_share_the_outer_buffer()
    {
        var inner = new SystemJsonByteSerializerProxy();
        var options = new JsonSerializerOptions();
        options.Converters.Add(new NestingConverter(inner));
        var sut = new SystemJsonByteSerializerProxy(options);
        var value = new Nested { Value = "outer" };

        using var payload = SerializedPayload.Serialize(sut, value);

        payload.Memory.ToArray().Should().Equal(sut.Serialize(value));
    }

    [Fact]
    public void The_raw_proxy_lends_the_callers_memory()
    {
        var bytes = new byte[] { 9, 8, 7 };
        var sut = new RawByteSerializerProxy();

        using var payload = SerializedPayload.Serialize(sut, new ReadOnlyMemory<byte>(bytes));

        MemoryMarshal.TryGetArray(payload.Memory, out var segment).Should().BeTrue();
        segment.Array.Should().BeSameAs(bytes);
    }

    [Fact]
    public void A_payload_made_from_borrowed_memory_leaves_it_alone_when_disposed()
    {
        var bytes = new byte[] { 1, 2 };
        var payload = new SerializedPayload(bytes);

        payload.Dispose();

        payload.Memory.ToArray().Should().Equal(1, 2);
    }

    private static string Outcome(Func<byte[]> serialize)
    {
        try
        {
            return System.Text.Encoding.UTF8.GetString(serialize());
        }
        catch (Exception ex)
        {
            return ex.GetType().Name;
        }
    }

    /// <summary>Serializable for xunit so each theory row is enumerated on its own.</summary>
    public class Poco : IXunitSerializable
    {
        public string? Name { get; set; }

        public int Count { get; set; }

        public string? Missing { get; set; }

        public List<string>? Tags { get; set; }

        public void Deserialize(IXunitSerializationInfo info)
        {
            Name = info.GetValue<string?>(nameof(Name));
            Count = info.GetValue<int>(nameof(Count));
            Missing = info.GetValue<string?>(nameof(Missing));
            Tags = info.GetValue<string[]?>(nameof(Tags))?.ToList();
        }

        public void Serialize(IXunitSerializationInfo info)
        {
            info.AddValue(nameof(Name), Name);
            info.AddValue(nameof(Count), Count);
            info.AddValue(nameof(Missing), Missing);
            info.AddValue(nameof(Tags), Tags?.ToArray());
        }
    }

    public sealed class DerivedPoco : Poco
    {
        public string? Extra { get; set; }
    }

    public sealed class Nested
    {
        public string? Value { get; set; }
    }

    /// <summary>Adds overloads beside the virtual members without overriding them.</summary>
    private sealed class OverloadingSerializer : SystemJsonByteSerializerProxy
    {
#pragma warning disable S1144, S1172, IDE0060 // the added overloads are the case under test
        public static byte[] Serialize(string value, bool indented) => System.Text.Encoding.UTF8.GetBytes(indented ? value : value.Trim());

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value, int unused) => SerializeToMemory(value);
#pragma warning restore S1144, S1172, IDE0060
    }

    private sealed class PrefixingSerializer : SystemJsonByteSerializerProxy
    {
        public override byte[]? Serialize(object? value) => [0xFF, .. base.Serialize(value)!];
    }

    /// <summary>Two root values: only the writer's own validation would reject it.</summary>
    private sealed class TwoValuesConverter : JsonConverter<Nested>
    {
        public override Nested Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, Nested value, JsonSerializerOptions options)
        {
            writer.WriteStringValue("a");
            writer.WriteStringValue("b");
        }
    }

    private sealed class NullHandlingConverter : JsonConverter<Nested>
    {
        public override bool HandleNull => true;

        public override Nested Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, Nested? value, JsonSerializerOptions options) =>
            writer.WriteStringValue(value is null ? "handled-null" : value.Value);
    }

    /// <summary>Applies to every value through the <see cref="object"/> contract; the inner write uses the runtime type.</summary>
    private sealed class WrappingObjectConverter : JsonConverter<object>
    {
        public override object? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) => throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, object value, JsonSerializerOptions options)
        {
            writer.WriteStartObject();
            writer.WritePropertyName("wrapped");
            JsonSerializer.Serialize(writer, value, value.GetType(), options);
            writer.WriteEndObject();
        }
    }

    private sealed class NullableIntConverter : JsonConverter<int?>
    {
        public override int? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, int? value, JsonSerializerOptions options) =>
            writer.WriteStringValue("nullable-contract");
    }

    /// <summary>Serializes its value through another proxy mid-write, as a converter that embeds JSON would.</summary>
    private sealed class NestingConverter(SystemJsonByteSerializerProxy inner) : JsonConverter<Nested>
    {
        public override Nested Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            throw new NotSupportedException();

        public override void Write(Utf8JsonWriter writer, Nested value, JsonSerializerOptions options)
        {
            using var embedded = SerializedPayload.Serialize(inner, value.Value);
            writer.WriteStringValue(System.Text.Encoding.UTF8.GetString(embedded.Memory.Span));
        }
    }
}
