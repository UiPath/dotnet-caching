using Microsoft.Extensions.DependencyInjection;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The router's envelope is marked header-free, keeps a memory path it has, and fails a write that would read back as a header.</summary>
public sealed class HeaderFreeEnvelopeTests
{
    // The library's header rule (ValueHeader): 0x01 to 0x1F except tab, line feed and carriage return.
    private static readonly HashSet<int> HeaderBytes = [.. Enumerable.Range(0x01, 0x1F).Except([0x09, 0x0A, 0x0D])];

    [Fact]
    public void The_header_byte_check_matches_the_library_rule_for_every_first_byte()
    {
        for (var b = 0; b < 256; b++)
        {
            HeaderFreeEnvelope.StartsWithHeaderByte([(byte)b, 0x7B]).Should().Be(HeaderBytes.Contains(b), $"byte 0x{b:X2}");
        }

        HeaderFreeEnvelope.StartsWithHeaderByte([]).Should().BeFalse();
    }

    [Fact]
    public void The_envelope_is_wrapped_once_and_reads_and_writes_through()
    {
        var wrapped = HeaderFreeEnvelope.Wrap(new InPlaceEnvelopeProxy());

        wrapped.Should().BeAssignableTo<IHeaderFreeSerializerProxy>();
        wrapped.Should().NotBeAssignableTo<IMemorySerializerProxy>("the envelope has no memory path to keep");
        HeaderFreeEnvelope.Wrap(wrapped).Should().BeSameAs(wrapped);
        var bytes = wrapped.Serialize(new List<long> { 1, 2 });
        bytes.Should().Equal(new InPlaceEnvelopeProxy().Serialize(new List<long> { 1, 2 }));
        wrapped.Deserialize<List<long>>(bytes).Should().Equal(1, 2);
        wrapped.Serialize(null).Should().BeNull();
    }

    [Fact]
    public void A_memory_path_is_kept_and_checked()
    {
        var wrapped = HeaderFreeEnvelope.Wrap(new MemoryEnvelope([0x7B, 0x7D]));

        var memory = wrapped.Should().BeAssignableTo<IMemorySerializerProxy>().Subject;
        memory.SerializeToMemory("x").ToArray().Should().Equal(0x7B, 0x7D);
        var header = (IMemorySerializerProxy)HeaderFreeEnvelope.Wrap(new MemoryEnvelope([0x10, 0x7B]));
        header.Invoking(p => p.SerializeToMemory("x")).Should().Throw<InvalidOperationException>().WithMessage("*0x10*");
    }

    [Fact]
    public void A_slice_is_forwarded_to_the_memory_envelope_without_a_copy()
    {
        var inner = new MemoryEnvelope([0x7B, 0x7D]);
        var wrapped = (IMemorySerializerProxy)HeaderFreeEnvelope.Wrap(inner);
        var slice = new byte[] { 0, 0x7B, 0x7D, 0 }.AsMemory(1, 2);

        wrapped.DeserializeFromMemory<string>(slice);

        inner.LastMemory.Equals(slice).Should().BeTrue();
    }

    [Fact]
    public void A_write_that_would_read_back_as_a_header_fails()
    {
        var wrapped = HeaderFreeEnvelope.Wrap(new MemoryEnvelope([0x1F, 0x00]));

        wrapped.Invoking(p => p.Serialize("x")).Should().Throw<InvalidOperationException>().WithMessage("*0x1F*");
    }

    [Fact]
    public void A_proxy_marked_by_someone_else_is_still_wrapped_so_its_writes_are_checked()
    {
        var array = HeaderFreeEnvelope.Wrap(new MarkedEnvelope([0x0F, 0x7B]));
        var memory = HeaderFreeEnvelope.Wrap(new MarkedMemoryEnvelope([0x0F, 0x7B]));

        array.Should().BeOfType<HeaderFreeEnvelope>();
        array.Invoking(p => p.Serialize("x")).Should().Throw<InvalidOperationException>().WithMessage("*0x0F*");
        memory.Should().BeOfType<HeaderFreeMemoryEnvelope>();
        ((IMemorySerializerProxy)memory).Invoking(p => p.SerializeToMemory("x")).Should().Throw<InvalidOperationException>().WithMessage("*0x0F*");
    }

    [Fact]
    public void The_router_stack_registers_the_envelope_as_header_free()
    {
        var stack = new ServiceCollection();

        RouterServiceCollectionExtensions.AddEnvelope(stack, new InPlaceEnvelopeProxy());

        using var provider = stack.BuildServiceProvider();
        provider.GetRequiredService<ISerializerProxy<byte[]>>().Should().BeOfType<HeaderFreeEnvelope>();
    }

    private sealed class MarkedEnvelope(byte[] bytes) : ISerializerProxy<byte[]>, IHeaderFreeSerializerProxy
    {
        public byte[]? Serialize(object? value) => bytes;

        public T? Deserialize<T>(byte[]? value) => default;

        public bool TryDeserialize<T>(string? value, out T? result)
        {
            result = default;
            return false;
        }

        public bool TryDeserialize<T>(object? value, out T? result)
        {
            result = default;
            return false;
        }
    }

    private sealed class MarkedMemoryEnvelope(byte[] bytes) : IMemorySerializerProxy, IHeaderFreeSerializerProxy
    {
        public byte[]? Serialize(object? value) => bytes;

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) => bytes;

        public T? Deserialize<T>(byte[]? value) => default;

        public bool TryDeserialize<T>(string? value, out T? result)
        {
            result = default;
            return false;
        }

        public bool TryDeserialize<T>(object? value, out T? result)
        {
            result = default;
            return false;
        }
    }

    private sealed class MemoryEnvelope(byte[] bytes) : IMemorySerializerProxy
    {
        public ReadOnlyMemory<byte> LastMemory { get; private set; }

        public byte[]? Serialize(object? value) => bytes;

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) => bytes;

        public T? Deserialize<T>(byte[]? value) => default;

        public T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value)
        {
            LastMemory = value;
            return default;
        }

        public bool TryDeserialize<T>(string? value, out T? result)
        {
            result = default;
            return false;
        }

        public bool TryDeserialize<T>(object? value, out T? result)
        {
            result = default;
            return false;
        }
    }
}
