using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

// The byte seam decodes with no knowledge of the key's life, so only a frame without a window gives its value there.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RedisCacheFrameDecodeTests(RedisContainerFixture fixture)
{
    private static readonly CachePolicy Registered = new() { Serializer = new SerializerPolicy { Write = "registered" } };
    private static readonly EntryValidators Validators = EntryValidators.From("\"v1\"", null)!;

    public enum Inner
    {
        Json,
        FormatHeader,
        CachedNull,
    }

    [Theory]
    [InlineData(Inner.Json)]
    [InlineData(Inner.FormatHeader)]
    [InlineData(Inner.CachedNull)]
    public void A_frame_without_a_window_decodes_to_its_inner_value(Inner inner)
    {
        using var provider = Build();
        var codec = Codec(provider);
        var policy = inner == Inner.FormatHeader ? Registered : null;
        var bytes = inner == Inner.CachedNull ? [] : codec.Encode("value", policy);
        var framed = EntryFrame.Write(bytes, DateTimeOffset.MaxValue, TimeSpan.Zero, Validators);

        var (outcome, value) = codec.Decode<string>(framed, policy);

        outcome.Should().Be(SnapshotOutcome.Found);
        value.Should().Be(inner == Inner.CachedNull ? null : "value");
    }

    [Fact]
    public void A_headerless_value_that_starts_with_0x0E_but_is_no_frame_reaches_the_serializer()
    {
        var proxy = new RawBytesProxy();
        using var provider = Build(proxy);
        byte[] stored = [0x0E, 0x07, 0x01, 0x02];

        var (outcome, value) = Codec(provider).Decode<byte[]>(stored, null);

        outcome.Should().Be(SnapshotOutcome.Found);
        value.Should().Equal(stored);
        proxy.Seen.Should().Equal(stored);
    }

    [Fact]
    public void A_malformed_frame_is_unreadable_on_the_sniff_path()
    {
        using var provider = Build();

        // Version 1 and a window flag, cut short before the window: no frame, and no serializer owns 0x0E.
        var (outcome, _) = Codec(provider).Decode<string>([0x0E, 0x01, 0x01, 0x00], Registered, quiet: true);

        outcome.Should().Be(SnapshotOutcome.Unreadable);
    }

    [Fact]
    public void A_frame_with_a_window_is_absent_on_a_decode_that_cannot_judge_it()
    {
        using var provider = Build();
        var codec = Codec(provider);
        var framed = EntryFrame.Write(codec.Encode("value", null), DateTimeOffset.FromUnixTimeSeconds(4_000_000_000), TimeSpan.FromMinutes(1), null);

        codec.Decode<string>(framed, null).Outcome.Should().Be(SnapshotOutcome.Absent);
    }

    private static IByteCodecCache Codec(ServiceProvider provider) =>
        (IByteCodecCache)provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);

    private ServiceProvider Build(ISerializerProxy<byte[]>? proxy = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        var services = new ServiceCollection();
        if (proxy is not null)
        {
            services.AddSingleton(proxy);
        }

        return services
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.CacheNullValues = true;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                    });
                    if (proxy is null)
                    {
                        b.AddValueSerializer("registered", [0x10], _ => new PassthroughValueSerializer(0x10));
                    }
                },
                o => o.KeyNamespace = "framedecode")
            .BuildServiceProvider();
    }

    /// <summary>A custom headerless serializer that hands back the bytes it is given.</summary>
    private sealed class RawBytesProxy : ISerializerProxy<byte[]>
    {
        public byte[]? Seen { get; private set; }

        public byte[]? Serialize(object? value) => (byte[]?)value;

        public T? Deserialize<T>(byte[]? value)
        {
            Seen = value;
            return (T?)(object?)value;
        }

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }
}
