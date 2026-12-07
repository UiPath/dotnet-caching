using System.Text;

namespace UiPath.Caching.Tests.Redis;

internal static class EntryFrameVectors
{
    private static readonly string[] JsonValues = ["{}", "[]", "\"text\"", "123", "true", "null", " \t\r\n{}"];

    public static byte[] FullFrame { get; } =
    [
        0x0E, 1, 7,
        0, 0, 0, 0, 0, 0, 0, 0,
        1, 0, 0, 0,
        1, 0, 0, 0, 0, 0, 0, 0,
        2, 0, (byte)'o', (byte)'k',
    ];

    public static byte[] DeadlineFrame { get; } =
    [
        0x0E, 1, 0x16,
        1, 0, 0, 0, 0, 0, 0, 0,
        1, 0, 0, 0, 0, 0, 0, 0,
        2, 0, (byte)'o', (byte)'k',
    ];

    public static byte[] InvalidUtf8 { get; } = [0x0E, 1, 4, 1, 0, 0xFF];

    public static TheoryData<int> TruncatedLengths => [.. Enumerable.Range(0, FullFrame.Length)];

    public static TheoryData<string> JsonText => [.. JsonValues];

    public static TheoryData<string, byte[], bool> GrammarCases
    {
        get
        {
            var cases = new TheoryData<string, byte[], bool>
            {
                { "all fields with empty inner", FullFrame, true },
                { "deadline with validators and empty inner", DeadlineFrame, true },
                { "invalid UTF-8", InvalidUtf8, true },
                { "expiration before the representable range", [0x0E, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0x80, 1, 0, 0, 0], true },
                { "last modified after the representable range", [0x0E, 1, 2, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F], true },
                { "maximum ETag", ETag(1024), true },
                { "oversized ETag", ETag(1025), false },
                { "unknown version", WithByte(1, 2), false },
                { "reserved flag", WithByte(2, 0x87), false },
                { "no flags", WithByte(2, 0), false },
                { "zero window", WithByte(11, 0), false },
                { "ETag past end", WithByte(23, 3), false },
                { "zero ETag length", WithByte(23, 0), false },
                { "nested frame", WithInner(0x0E), false },
                { "nested tombstone", WithInner(0x0F), false },
            };

            foreach (var length in Enumerable.Range(0, FullFrame.Length))
            {
                cases.Add($"truncated at {length}", FullFrame[..length], false);
            }

            foreach (var row in JsonText)
            {
                cases.Add($"JSON {row.Data}", Encoding.UTF8.GetBytes(row.Data), false);
            }

            return cases;
        }
    }

    public static byte[] WithByte(int index, byte value)
    {
        var bytes = FullFrame.ToArray();
        bytes[index] = value;
        return bytes;
    }

    public static byte[] WithInner(byte header) => [.. FullFrame, header];

    private static byte[] ETag(int length) => [0x0E, 1, 4, (byte)length, (byte)(length >> 8), .. Enumerable.Repeat((byte)'x', length)];
}
