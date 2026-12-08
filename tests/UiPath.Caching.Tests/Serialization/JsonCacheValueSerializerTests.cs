using System.Buffers;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.Serialization;

[Collection("RedisIntegration")]
public sealed class JsonCacheValueSerializerTests(RedisContainerFixture fixture)
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("string")]
    [InlineData("long")]
    [InlineData("object")]
    [InlineData("null")]
    [InlineData("byte[]")]
    public void Serialize_writes_the_bytes_the_default_proxy_writes(string kind)
    {
        object? value = kind switch
        {
            "string" => "text",
            "long" => 42L,
            "object" => new Sample("n", 7),
            "byte[]" => new byte[] { 0x01, 0, 255 },
            _ => null,
        };
        var target = new ArrayBufferWriter<byte>();

        var id = new JsonCacheValueSerializer(Web).Serialize(value, target);

        id.Should().Be(0x01);
        target.WrittenSpan.ToArray().Should().Equal(new SystemJsonByteSerializerProxy(Web).Serialize(value));
    }

    [Fact]
    public void Deserialize_reads_a_multi_segment_sequence()
    {
        var json = JsonSerializer.SerializeToUtf8Bytes(new Sample("split", 3), Web);
        var first = new Segment(json.AsMemory(0, 5), 0);
        var last = first.Append(json.AsMemory(5, 4)).Append(json.AsMemory(9));

        var read = new JsonCacheValueSerializer(Web).Deserialize<Sample>(CacheValueFormats.Json, new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length));

        read.Should().Be(new Sample("split", 3));
    }

    [Fact]
    public void Deserialize_throws_on_another_format_id_and_on_truncated_JSON()
    {
        var sut = new JsonCacheValueSerializer(null);
        var json = "{\"Name\":\"n\",\"Count\":7}"u8.ToArray();
        var first = new Segment(json.AsMemory(0, 4), 0);
        var last = first.Append(json.AsMemory(4, 6));

        var otherId = () => sut.Deserialize<Sample>(0x02, new ReadOnlySequence<byte>(json));
        var truncated = () => sut.Deserialize<Sample>(CacheValueFormats.Json, new ReadOnlySequence<byte>(json, 0, json.Length - 1));
        var truncatedSegments = () => sut.Deserialize<Sample>(CacheValueFormats.Json, new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length));
        var trailing = () => sut.Deserialize<Sample>(CacheValueFormats.Json, new ReadOnlySequence<byte>([.. json, (byte)'1']));

        otherId.Should().Throw<InvalidOperationException>().WithMessage("*0x02*");
        truncated.Should().Throw<JsonException>();
        truncatedSegments.Should().Throw<JsonException>();
        trailing.Should().Throw<JsonException>();
    }

    [Fact]
    public void A_null_value_writes_the_null_literal()
    {
        var sut = new JsonCacheValueSerializer(null);
        var target = new ArrayBufferWriter<byte>();

        sut.Serialize<Sample?>(null, target);

        target.WrittenSpan.ToArray().Should().Equal("null"u8.ToArray());
        sut.Deserialize<Sample>(CacheValueFormats.Json, new ReadOnlySequence<byte>(target.WrittenMemory)).Should().BeNull();
    }

    [Fact]
    public void Without_options_the_registration_takes_the_options_the_default_proxy_resolves()
    {
        using var provider = new ServiceCollection()
            .AddLogging()
            .AddSingleton(Web)
            .AddCaching(b => b.AddJsonValueSerializer(), _ => { })
            .BuildServiceProvider();

        provider.GetRequiredService<ValueSerializerRegistry>().TryResolve("json-headered", out var serializer).Should().BeTrue();
        var target = new ArrayBufferWriter<byte>();
        serializer!.Serialize(new Sample("n", 7), target);

        target.WrittenSpan.ToArray().Should().Equal(provider.GetRequiredService<ISerializerProxy<byte[]>>().Serialize(new Sample("n", 7)));
        target.WrittenSpan.ToArray().Should().Equal(JsonSerializer.SerializeToUtf8Bytes(new Sample("n", 7), Web));
    }

    [Fact]
    [Trait("Category", "Integration")]
    public async Task A_cache_without_the_registration_writes_and_reads_headerless_JSON_as_before()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var provider = new ServiceCollection()
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis();
                },
                o => o.KeyNamespace = $"jv{Guid.NewGuid():N}"[..10])
            .BuildServiceProvider();
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var key = $"it-{Guid.NewGuid():N}";
        var value = new Sample("plain", 1);
        await using var raw = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);

        await cache.SetAsync(key, value, policy: null, Ct);

        var stored = (byte[])(await raw.GetDatabase().StringGetAsync(RedisTestKeys.Keys(raw, $"*{key}*").Single()))!;
        stored.Should().Equal(new SystemJsonByteSerializerProxy().Serialize(value));
        (await cache.GetAsync<Sample>(key, policy: null, Ct)).Should().Be(value);
    }

    public sealed record Sample(string Name, int Count);

    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(ReadOnlyMemory<byte> memory, long runningIndex)
        {
            Memory = memory;
            RunningIndex = runningIndex;
        }

        public Segment Append(ReadOnlyMemory<byte> memory)
        {
            var next = new Segment(memory, RunningIndex + Memory.Length);
            Next = next;
            return next;
        }
    }
}
