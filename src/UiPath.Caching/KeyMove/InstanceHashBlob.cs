using System.Buffers.Text;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A hash as one value, for the witness sample: its remaining life in milliseconds, then each field and value prefixed by its length, all followed by a colon.</summary>
internal static class InstanceHashBlob
{
    // HGETALL and PTTL of KEYS-named key as one string, or false for an absent key.
    internal const string Lua = """
        local function hash_blob(key)
          local entries = redis.call('HGETALL', key)
          if #entries == 0 then return false end
          local parts = {redis.call('PTTL', key) .. ':'}
          for i = 1, #entries do parts[#parts + 1] = #entries[i] .. ':' .. entries[i] end
          return table.concat(parts)
        end
        """ + "\n";

    private const byte Separator = (byte)':';
    private const string Malformed = "The hash sample is not in the expected form.";

    /// <summary>The fields and the life of a blob; the life is -1 for a hash with no expiry.</summary>
    internal static (HashEntry[] Entries, long TtlMilliseconds) Decode(RedisValue blob)
    {
        ReadOnlySpan<byte> bytes = ((ReadOnlyMemory<byte>)blob).Span;
        var ttl = Number(ref bytes);
        var entries = new List<HashEntry>();
        while (!bytes.IsEmpty)
        {
            var name = Chunk(ref bytes);
            var value = Chunk(ref bytes);
            entries.Add(new HashEntry(name, value));
        }

        return ([.. entries], ttl);
    }

    private static long Number(ref ReadOnlySpan<byte> bytes)
    {
        var end = bytes.IndexOf(Separator);
        if (end < 0 || !Utf8Parser.TryParse(bytes[..end], out long number, out var used) || used != end)
        {
            throw new FormatException(Malformed);
        }

        bytes = bytes[(end + 1)..];
        return number;
    }

    private static byte[] Chunk(ref ReadOnlySpan<byte> bytes)
    {
        var length = Number(ref bytes);
        if (length < 0 || length > bytes.Length)
        {
            throw new FormatException(Malformed);
        }

        var chunk = bytes[..(int)length].ToArray();
        bytes = bytes[(int)length..];
        return chunk;
    }
}
