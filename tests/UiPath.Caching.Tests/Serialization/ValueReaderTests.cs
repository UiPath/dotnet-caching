using System.Buffers;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using UiPath.Caching.Config;
using UiPath.Caching.Serialization;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Serialization;

public class ValueReaderTests
{
    // Leading spaces are valid JSON, so the stored value is large and the value read from it is small.
    private const int PaddedLength = 64 * 1024;
    private static readonly CachePolicy NamesASerializer = new() { Serializer = new SerializerPolicy { Write = "fast" } };
    private static readonly byte[] TextJson = Encoding.UTF8.GetBytes("\"text\"");

    public static TheoryData<string, string> JsonValues() => new()
    {
        { "\"text\"", "string" },
        { "42", "number" },
        { "null", "null literal" },
        { "  {\"a\":1}", "space-led object" },
        { "\n[1]", "newline-led array" },
        { "\r\n\"x\"", "return-led string" },
        { "\t7", "tab-led number" },
    };

    public static TheoryData<string, bool, bool> Sniffing() => new()
    {
        { "exact json proxy, no policy", false, true },
        { "exact json proxy, policy names a serializer", true, true },
        { "subclass, no policy", false, false },
        { "subclass, policy names a serializer", true, true },
        { "raw proxy, no policy", false, false },
        { "raw proxy, policy names a serializer", true, true },
        { "custom proxy, no policy", false, false },
        { "custom proxy, policy names a serializer", true, true },
    };

    [Fact]
    public void A_header_picks_the_serializer_and_is_sliced_off()
    {
        var fast = new PassthroughValueSerializer(0x10, 0x11);
        var sut = Reader(registry: Registry(("fast", fast)));

        var outcome = sut.Read<byte[]>([0x11, 1, 2, 3]);

        outcome.IsUnreadable.Should().BeFalse();
        outcome.Value.Should().Equal(1, 2, 3);
        fast.LastFormatId.Should().Be(0x11);
    }

    [Fact]
    public void A_headered_value_reads_through_the_serializer_that_owns_its_id()
    {
        var first = new PassthroughValueSerializer(0x10);
        var second = new PassthroughValueSerializer(0x12);
        var sut = Reader(registry: Registry(("first", first), ("second", second)));

        sut.Read<string>([0x12, (byte)'o', (byte)'k']).Value.Should().Be("ok");

        first.Deserialized.Should().Be(0);
        second.Deserialized.Should().Be(1);
    }

    [Fact]
    public void An_extended_id_is_the_marker_plus_one_byte()
    {
        var fast = new PassthroughValueSerializer(0x105);
        var sut = Reader(registry: Registry(("fast", fast)));

        var outcome = sut.Read<byte[]>([0x1F, 0x05, 9, 8]);

        outcome.Value.Should().Equal(9, 8);
        fast.LastFormatId.Should().Be(0x105);
    }

    [Fact]
    public void An_unregistered_id_is_unreadable_and_names_the_id()
    {
        var fast = new PassthroughValueSerializer(0x10);
        var sut = Reader(registry: Registry(("fast", fast)));

        var outcome = sut.Read<string>([0x11, 1]);

        outcome.IsUnreadable.Should().BeTrue();
        outcome.UnreadableFormat.Should().Be(0x11);
        outcome.Value.Should().BeNull();
        fast.Deserialized.Should().Be(0);
    }

    [Fact]
    public void A_serializer_that_throws_is_a_miss_with_its_failure_and_not_an_unreadable_format()
    {
        var sut = Reader(registry: Registry(("bad", new ThrowingValueSerializer())));

        var outcome = sut.Read<string>([0x10, 1, 2]);

        outcome.IsUnreadable.Should().BeFalse();
        outcome.IsMiss.Should().BeTrue();
        outcome.UnreadableFormat.Should().Be(0);
        outcome.Failure.Should().BeOfType<InvalidDataException>();
        outcome.Value.Should().BeNull();
    }

    [Theory]
    [InlineData(typeof(ObjectDisposedException))]
    [InlineData(typeof(InvalidOperationException))]
    [InlineData(typeof(NotSupportedException))]
    public void Whatever_a_known_serializer_throws_is_a_miss_that_keeps_the_key(Type failure)
    {
        var sut = Reader(registry: Registry(("bad", new ThrowingValueSerializer { Failure = (Exception)Activator.CreateInstance(failure, "x")! })));

        var outcome = sut.Read<string>([0x10, 1, 2]);

        outcome.IsUnreadable.Should().BeFalse();
        outcome.Failure.Should().BeOfType(failure);
    }

    [Fact]
    public void An_out_of_memory_failure_is_never_swallowed()
    {
        var sut = Reader(registry: Registry(("bad", new ThrowingValueSerializer { Failure = new OutOfMemoryException() })));

        var act = () => sut.Read<string>([0x10, 1, 2]);

        act.Should().Throw<OutOfMemoryException>();
    }

    [Fact]
    public void An_out_of_memory_from_headerless_json_is_a_miss_as_with_no_registry()
    {
        var sut = Reader(new OutOfMemoryProxy());

        var outcome = sut.Read<string>([0x22, 0x61, 0x22]);

        outcome.Failure.Should().BeOfType<OutOfMemoryException>();
        outcome.IsMiss.Should().BeTrue();
        outcome.IsUnreadable.Should().BeFalse();
    }

    [Fact]
    public void A_header_with_no_body_goes_to_the_serializer_and_fails_with_it()
    {
        var sut = Reader(registry: Registry(("bad", new ThrowingValueSerializer())));

        var outcome = sut.Read<string>([0x10]);

        outcome.IsUnreadable.Should().BeFalse();
        outcome.Failure.Should().NotBeNull();
    }

    [Fact]
    public void Json_that_does_not_parse_still_throws()
    {
        var sut = Reader();

        var act = () => sut.Read<string>(Encoding.UTF8.GetBytes("{not json"));

        act.Should().Throw<JsonException>();
    }

    [Fact]
    public void An_unknown_id_has_no_failure() => Reader().Read<string>([0x1E, 1]).Failure.Should().BeNull();

    [Fact]
    public void An_unregistered_extended_id_is_unreadable()
    {
        var sut = Reader(registry: Registry(("fast", new PassthroughValueSerializer(0x105))));

        sut.Read<string>([0x1F, 0x06, 1]).UnreadableFormat.Should().Be(0x106);
    }

    [Fact]
    public void A_lone_extended_marker_is_unreadable()
    {
        var sut = Reader();

        var outcome = sut.Read<string>([0x1F]);

        outcome.IsUnreadable.Should().BeTrue();
        outcome.UnreadableFormat.Should().Be(-1);
    }

    [Theory]
    [MemberData(nameof(JsonValues))]
    public void Headerless_bytes_read_as_json_even_when_serializers_are_registered(string json, string because)
    {
        var fast = new PassthroughValueSerializer();
        var sut = Reader(registry: Registry(("fast", fast)));

        var outcome = sut.Read<JsonElement>(Encoding.UTF8.GetBytes(json));

        outcome.IsUnreadable.Should().BeFalse(because);
        outcome.Value.GetRawText().Should().Be(JsonElement.Parse(json).GetRawText(), because);
        fast.Deserialized.Should().Be(0, because);
    }

    [Fact]
    public void A_base64_byte_array_written_by_the_default_proxy_reads_back()
    {
        var proxy = new SystemJsonByteSerializerProxy();
        var original = new byte[] { 2, 3, 0xFF, 0x10 };
        var sut = Reader(proxy);

        sut.Read<byte[]>(proxy.Serialize(original)!).Value.Should().Equal(original);
    }

    [Fact]
    public void A_cached_null_literal_reads_as_null()
    {
        var proxy = new SystemJsonByteSerializerProxy();

        Reader(proxy).Read<string>(proxy.Serialize(null)!).Value.Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Sniffing))]
    public void Sniffing_is_gated_by_the_proxy_and_the_policy(string scenario, bool withPolicy, bool expected)
    {
        ISerializerProxy<byte[]> proxy = scenario.Split(',')[0] switch
        {
            "exact json proxy" => new SystemJsonByteSerializerProxy(),
            "subclass" => new JsonSubclass(),
            "raw proxy" => new RawByteSerializerProxy(),
            _ => new CustomProxy(),
        };

        Reader(proxy).SniffsFor(withPolicy ? NamesASerializer : null).Should().Be(expected, scenario);
    }

    [Theory]
    [InlineData("json")]
    [InlineData("JSON")]
    [InlineData("Json")]
    public void A_json_policy_does_not_open_the_gate_for_a_raw_proxy(string write)
    {
        var jsonPolicy = new CachePolicy { Serializer = new SerializerPolicy { Write = write } };

        Reader(new RawByteSerializerProxy()).SniffsFor(jsonPolicy).Should().BeFalse();
        Reader(new CustomProxy()).SniffsFor(jsonPolicy).Should().BeFalse();
        Reader(new JsonSubclass()).SniffsFor(jsonPolicy).Should().BeFalse();
    }

    [Fact]
    public void A_json_policy_that_lists_other_formats_to_read_does_not_open_the_gate_for_a_raw_proxy()
    {
        var migratingBack = new CachePolicy { Serializer = new SerializerPolicy { Write = "json", Read = ["json", "fast"] } };

        Reader(new RawByteSerializerProxy()).SniffsFor(migratingBack).Should().BeFalse();
    }

    [Theory]
    [InlineData("json")]
    [InlineData("fast")]
    public void The_default_json_proxy_sniffs_whatever_the_policy_writes(string write)
    {
        var policy = new CachePolicy { Serializer = new SerializerPolicy { Write = write, Read = ["json", "fast"] } };

        Reader(new SystemJsonByteSerializerProxy()).SniffsFor(policy).Should().BeTrue();
    }

    [Fact]
    public void A_resolved_write_serializer_opens_the_gate_for_a_raw_proxy()
    {
        var resolved = CachePolicyMerger.WithWriteSerializer(new CachePolicy(), new PassthroughValueSerializer());

        Reader(new RawByteSerializerProxy()).SniffsFor(resolved).Should().BeTrue();
    }

    [Fact]
    public void A_policy_without_a_write_serializer_does_not_open_the_gate()
    {
        var readsOnly = new CachePolicy { Serializer = new SerializerPolicy { Read = ["fast"] } };

        Reader(new RawByteSerializerProxy()).SniffsFor(readsOnly).Should().BeFalse();
    }

    [Fact]
    public void An_empty_registry_never_sniffs()
    {
        var sut = Reader(registry: ValueSerializerRegistry.Empty);

        sut.SniffsFor(null).Should().BeFalse();
        sut.SniffsFor(NamesASerializer).Should().BeFalse();
    }

    [Fact]
    public void The_default_proxy_reads_a_part_of_an_array_in_place()
    {
        var array = new byte[1 + PaddedLength];
        array.AsSpan().Fill((byte)' ');
        array[^1] = (byte)'7';
        ReadOnlyMemory<byte> part = array.AsMemory(1);
        var sut = Reader();
        sut.Read<int>(part).Value.Should().Be(7);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var outcome = sut.Read<int>(part);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        outcome.Value.Should().Be(7);
        outcome.IsMiss.Should().BeFalse();
        allocated.Should().BeLessThan(PaddedLength, "a copy of the part would allocate its {0} bytes", PaddedLength);
    }

    [Fact]
    public void The_default_proxy_reads_the_memory_of_a_null_array_as_no_value()
    {
        var outcome = Reader().Read<string>(default(ReadOnlyMemory<byte>));

        outcome.Value.Should().BeNull();
        outcome.IsMiss.Should().BeFalse();
    }

    [Fact]
    public void A_subclass_of_the_default_proxy_reads_a_part_of_an_array_through_its_own_Deserialize()
    {
        var proxy = new RecordingJsonSubclass();

        var outcome = Reader(proxy).Read<string>(Part(TextJson, offset: 1, after: 0, out _));

        outcome.Value.Should().Be("text");
        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().Equal(TextJson);
    }

    [Fact]
    public void A_proxy_other_than_the_default_gets_the_array_of_memory_that_spans_all_of_it()
    {
        var proxy = new RecordingProxy();
        var array = TextJson.ToArray();

        var outcome = Reader(proxy).Read<string>(new ReadOnlyMemory<byte>(array));

        outcome.Value.Should().Be("text");
        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().BeSameAs(array);
    }

    [Fact]
    public void A_proxy_other_than_the_default_gets_an_empty_array_as_it_is()
    {
        var proxy = new RecordingProxy();
        var empty = Array.Empty<byte>();

        Reader(proxy).Read<string>(new ReadOnlyMemory<byte>(empty)).Value.Should().BeNull();

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().BeSameAs(empty);
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(0, 1)]
    [InlineData(2, 3)]
    public void A_proxy_other_than_the_default_gets_a_copy_of_memory_that_is_a_part_of_an_array(int offset, int after)
    {
        var proxy = new RecordingProxy();

        var outcome = Reader(proxy).Read<string>(Part(TextJson, offset, after, out var array));

        outcome.Value.Should().Be("text");
        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().NotBeSameAs(array);
        proxy.LastRead.Should().Equal(TextJson);
    }

    [Fact]
    public void A_proxy_other_than_the_default_gets_null_for_the_memory_of_a_null_array()
    {
        var proxy = new RecordingProxy();
        var sut = Reader(proxy);

        sut.Read<string>(default(ReadOnlyMemory<byte>)).Value.Should().BeNull();

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().BeNull();
    }

    [Fact]
    public void A_null_array_reaches_a_proxy_other_than_the_default_as_null()
    {
        var proxy = new RecordingProxy();
        var sut = Reader(proxy);

        sut.Read<string>((byte[])null!).Value.Should().BeNull();

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().BeNull();
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(1, 0)]
    [InlineData(2, 3)]
    public void A_header_in_memory_gives_the_registered_serializer_the_body_in_place(int offset, int after)
    {
        var fast = new SegmentRecordingSerializer(0x11);
        var sut = Reader(registry: Registry(("fast", fast)));

        var outcome = sut.Read<byte[]>(Part([0x11, 1, 2, 3], offset, after, out var array));

        outcome.Value.Should().Equal(1, 2, 3);
        outcome.SourceFormat.Should().Be(0x11);
        fast.LastFormatId.Should().Be(0x11);
        fast.LastSource.Array.Should().BeSameAs(array, "the body is a view of the stored bytes, not a copy");
        fast.LastSource.Offset.Should().Be(offset + 1);
        fast.LastSource.Count.Should().Be(3);
    }

    [Fact]
    public void A_header_in_memory_with_no_registered_serializer_is_unreadable()
    {
        var sut = Reader(registry: Registry(("fast", new PassthroughValueSerializer(0x10))));

        var outcome = sut.Read<string>(Part([0x11, 1], offset: 1, after: 1, out _));

        outcome.IsUnreadable.Should().BeTrue();
        outcome.UnreadableFormat.Should().Be(0x11);
    }

    [Fact]
    public void A_slice_is_lent_to_a_memory_serializer_in_place()
    {
        var proxy = new RecordingMemoryProxy();
        var sut = Reader(proxy);

        var outcome = sut.Read<string>(Part(TextJson, offset: 2, after: 3, out var array));

        outcome.Value.Should().Be("text");
        proxy.ArrayReads.Should().Be(0);
        proxy.MemoryReads.Should().Be(1);
        MemoryMarshal.TryGetArray(proxy.LastMemory, out var lent).Should().BeTrue();
        lent.Array.Should().BeSameAs(array);
        lent.Offset.Should().Be(2);
        lent.Count.Should().Be(TextJson.Length);
    }

    [Fact]
    public void A_whole_array_goes_to_Deserialize_of_a_memory_serializer()
    {
        var proxy = new RecordingMemoryProxy();
        var sut = Reader(proxy);
        var array = TextJson.ToArray();

        sut.Read<string>(array).Value.Should().Be("text");

        proxy.MemoryReads.Should().Be(0);
        proxy.LastArray.Should().BeSameAs(array);
    }

    [Fact]
    public void A_memory_serializer_without_the_member_is_given_a_copy_of_the_slice()
    {
        var proxy = new ArrayOnlyMemoryProxy();
        var sut = Reader(proxy);

        sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _)).Value.Should().Be("text");

        proxy.LastRead.Should().Equal(TextJson);
    }

    [Fact]
    public void A_plain_proxy_is_given_a_copy_of_the_slice()
    {
        var proxy = new RecordingProxy();
        var sut = Reader(proxy);

        sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _)).Value.Should().Be("text");

        proxy.LastRead.Should().Equal(TextJson);
    }

    [Fact]
    public void A_subclass_that_overrides_only_Deserialize_has_it_called_for_a_slice()
    {
        var proxy = new RecordingJsonSubclass();
        var sut = Reader(proxy);

        sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _)).Value.Should().Be("text");

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().Equal(TextJson);
    }

    [Fact]
    public void A_subclass_that_implements_Deserialize_through_the_interface_has_it_called_for_a_slice()
    {
        var sut = Reader(new InterfaceJsonSubclass());

        sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _)).Value.Should().Be("decoded");
    }

    [Fact]
    public void A_subclass_that_overrides_DeserializeFromMemory_has_it_called_for_a_slice()
    {
        var proxy = new LendingJsonSubclass();
        var sut = Reader(proxy);

        sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _)).Value.Should().Be("text");

        proxy.MemoryReads.Should().Be(1);
    }

    [Fact]
    public void The_raw_proxy_does_not_hand_out_a_view_of_a_slice()
    {
        var sut = Reader(new RawByteSerializerProxy());
        var part = Part([0x7B, 1, 2], offset: 2, after: 3, out var array);

        var bytes = sut.Read<byte[]>(part).Value!;
        var memory = sut.Read<ReadOnlyMemory<byte>>(part).Value;
        array.AsSpan().Clear();

        bytes.Should().Equal(0x7B, 1, 2);
        memory.ToArray().Should().Equal(0x7B, 1, 2);
    }

    [Theory]
    [InlineData(typeof(InvalidOperationException))]
    [InlineData(typeof(JsonException))]
    public void An_exception_from_DeserializeFromMemory_surfaces_as_one_from_Deserialize(Type failure)
    {
        var thrown = (Exception)Activator.CreateInstance(failure, "x")!;
        var proxy = new RecordingMemoryProxy { Failure = thrown };
        var sut = Reader(proxy);

        var read = () => sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _));

        read.Should().Throw<Exception>().Which.Should().BeSameAs(thrown);
        proxy.MemoryReads.Should().Be(1);
    }

    [Fact]
    public void An_out_of_memory_from_DeserializeFromMemory_is_a_failed_read()
    {
        var proxy = new RecordingMemoryProxy { Failure = new OutOfMemoryException() };
        var sut = Reader(proxy);

        var outcome = sut.Read<string>(Part(TextJson, offset: 2, after: 3, out _));

        outcome.IsMiss.Should().BeTrue();
        proxy.MemoryReads.Should().Be(1);
    }

    /// <summary>The memory of <paramref name="value"/> inside a longer array, with other bytes before and after it.</summary>
    private static ReadOnlyMemory<byte> Part(byte[] value, int offset, int after, out byte[] array)
    {
        array = new byte[offset + value.Length + after];
        array.AsSpan().Fill(0xEE);
        value.CopyTo(array, offset);
        return new ReadOnlyMemory<byte>(array, offset, value.Length);
    }

    private static ValueSerializerRegistry Registry(params (string Name, ICacheValueSerializer Serializer)[] entries) =>
        new(entries.Select(e => RegistryEntry.Of(e.Name, e.Serializer)));

    private static ValueReader Reader(ISerializerProxy<byte[]>? json = null, ValueSerializerRegistry? registry = null) =>
        new(json ?? new SystemJsonByteSerializerProxy(), registry ?? Registry(("fast", new PassthroughValueSerializer())));

    private sealed class CustomProxy : ISerializerProxy<byte[]>
    {
        public byte[]? Serialize(object? value) => throw new NotSupportedException();

        public T? Deserialize<T>(byte[]? value) => throw new NotSupportedException();

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }

    private sealed class OutOfMemoryProxy : ISerializerProxy<byte[]>
    {
        public byte[]? Serialize(object? value) => throw new NotSupportedException();

        public T? Deserialize<T>(byte[]? value) => throw new OutOfMemoryException();

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }

    private sealed class RecordingProxy : ISerializerProxy<byte[]>
    {
        private readonly SystemJsonByteSerializerProxy _json = new();

        public int Reads { get; private set; }

        public byte[]? LastRead { get; private set; }

        public byte[]? Serialize(object? value) => throw new NotSupportedException();

        public T? Deserialize<T>(byte[]? value)
        {
            Reads++;
            LastRead = value;
            return _json.Deserialize<T>(value);
        }

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }

    private sealed class RecordingJsonSubclass : SystemJsonByteSerializerProxy
    {
        public int Reads { get; private set; }

        public byte[]? LastRead { get; private set; }

        public override T? Deserialize<T>(byte[]? value)
            where T : default
        {
            Reads++;
            LastRead = value;
            return base.Deserialize<T>(value);
        }
    }

    private sealed class InterfaceJsonSubclass : SystemJsonByteSerializerProxy, ISerializerProxy<byte[]>
    {
        T? ISerializerProxy<byte[]>.Deserialize<T>(byte[]? value)
            where T : default => (T)(object)"decoded";
    }

    private sealed class LendingJsonSubclass : SystemJsonByteSerializerProxy
    {
        public int MemoryReads { get; private set; }

        public override T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value)
            where T : default
        {
            MemoryReads++;
            return base.DeserializeFromMemory<T>(value);
        }
    }

    /// <summary>A memory serializer written before <c>DeserializeFromMemory</c>.</summary>
    private sealed class ArrayOnlyMemoryProxy : IMemorySerializerProxy
    {
        private readonly RecordingProxy _inner = new();

        public byte[]? LastRead => _inner.LastRead;

        public byte[]? Serialize(object? value) => throw new NotSupportedException();

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) => throw new NotSupportedException();

        public T? Deserialize<T>(byte[]? value) => _inner.Deserialize<T>(value);

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }

    /// <summary>Records where the body it is given lies, to tell a view of the stored bytes from a copy.</summary>
    private sealed class SegmentRecordingSerializer(int formatId) : ICacheValueSerializer
    {
        public IReadOnlyList<int> FormatIds { get; } = [formatId];

        public int LastFormatId { get; private set; }

        public ArraySegment<byte> LastSource { get; private set; }

        public int Serialize<T>(T value, IBufferWriter<byte> target) => throw new NotSupportedException();

        public T? Deserialize<T>(int formatId, ReadOnlySequence<byte> source)
        {
            LastFormatId = formatId;
            source.IsSingleSegment.Should().BeTrue();
            MemoryMarshal.TryGetArray(source.First, out var segment).Should().BeTrue();
            LastSource = segment;
            return (T)(object)source.ToArray();
        }
    }

#pragma warning disable S2094 // The subclass is the test subject.
    private sealed class JsonSubclass : SystemJsonByteSerializerProxy;
#pragma warning restore S2094
}
