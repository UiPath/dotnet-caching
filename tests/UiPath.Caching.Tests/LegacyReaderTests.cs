using System.Text.Json;
using StackExchange.Redis;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests;

public class LegacyReaderTests
{
    public static TheoryData<string, byte[]> Frames
    {
        get
        {
            var frames = new TheoryData<string, byte[]>();
            foreach (var row in EntryFrameVectors.GrammarCases)
            {
                var (name, bytes, valid) = row.Data;
                if (valid)
                {
                    frames.Add(name, bytes);
                }
            }

            frames.Add("window with JSON inner", EntryFrame.Write("\"value\""u8, DateTimeOffset.UnixEpoch, TimeSpan.FromSeconds(1), null));
            return frames;
        }
    }

    [Theory]
    [MemberData(nameof(Frames))]
    public void A_3_1_reader_with_the_default_proxy_fails_on_every_frame(string vector, byte[] frame)
    {
        var proxy = new SystemJsonByteSerializerProxy();

        AssertJsonFailure<string>(proxy, frame, vector);
        AssertJsonFailure<int>(proxy, frame, vector);
        AssertJsonFailure<Sample>(proxy, frame, vector);
        AssertJsonFailure<byte[]>(proxy, frame, vector);
    }

    [Theory]
    [MemberData(nameof(Frames))]
    public void A_3_1_reader_with_the_raw_proxy_returns_the_frame_as_the_value(string vector, byte[] frame)
    {
        var proxy = new RawByteSerializerProxy();

        var (found, bytes) = LegacyRead<byte[]>(frame, proxy);
        found.Should().BeTrue(vector);
        bytes.Should().Equal(frame, vector);
        LegacyRead<Memory<byte>>(frame, proxy).Value.ToArray().Should().Equal(frame, vector);
        LegacyRead<ReadOnlyMemory<byte>>(frame, proxy).Value.ToArray().Should().Equal(frame, vector);
    }

    [Theory]
    [MemberData(nameof(Frames))]
    public void A_3_1_raw_reader_falls_to_json_for_any_other_type(string vector, byte[] frame)
    {
        var proxy = new RawByteSerializerProxy();

        AssertJsonFailure<string>(proxy, frame, vector);
        AssertJsonFailure<int>(proxy, frame, vector);
        AssertJsonFailure<Sample>(proxy, frame, vector);
    }

    [Theory]
    [MemberData(nameof(Frames))]
    public void A_3_1_reader_with_a_custom_proxy_is_handed_the_whole_frame(string vector, byte[] frame)
    {
        var strict = Substitute.For<ISerializerProxy<byte[]>>();
        strict.Deserialize<string>(Arg.Any<byte[]>()).Returns(_ => throw new FormatException("Unexpected bytes"));
        var permissive = Substitute.For<ISerializerProxy<byte[]>>();
        permissive.Deserialize<string>(Arg.Any<byte[]>()).Returns("wrong value");

        var logged = new List<Exception>();
        LegacyReadOrMiss<string>(frame, strict, logged.Add).Should().Be((false, null), vector);
        logged.Should().ContainSingle().Which.Should().BeOfType<FormatException>();
        LegacyReadOrMiss<string>(frame, permissive, logged.Add).Should().Be((true, "wrong value"), vector);
        logged.Should().ContainSingle();

        strict.Received(1).Deserialize<string>(Arg.Is<byte[]>(bytes => bytes.SequenceEqual(frame)));
        permissive.Received(1).Deserialize<string>(Arg.Is<byte[]>(bytes => bytes.SequenceEqual(frame)));
    }

    private static void AssertJsonFailure<T>(ISerializerProxy<byte[]> proxy, byte[] frame, string vector)
    {
        var read = () => LegacyRead<T>(frame, proxy);
        read.Should().Throw<JsonException>(vector);
    }

    // The 3.1.2 read pipeline logs a command failure and returns its fallback.
    private static (bool Found, T? Value) LegacyReadOrMiss<T>(RedisValue value, ISerializerProxy<byte[]> serializer, Action<Exception> logFailure)
    {
        try
        {
            return LegacyRead<T>(value, serializer);
        }
        catch (Exception ex)
        {
            logFailure(ex);
            return (false, default);
        }
    }

    private static (bool Found, T? Value) LegacyRead<T>(RedisValue value, ISerializerProxy<byte[]> serializer)
    {
        if (value.IsNull)
        {
            return (false, default);
        }

        var deserialized = value.Length() == 0 ? default : serializer.Deserialize<T>(value);
        return CacheValueHelpers.IsDefault(deserialized) ? (false, default) : (true, deserialized);
    }

    private sealed record Sample(string Value);
}
