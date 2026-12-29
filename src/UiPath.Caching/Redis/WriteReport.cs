using System.Text;

namespace UiPath.Caching.Redis;

/// <summary>What a counted hash write tells its caller: the write count it reached, and the fields a peer can apply.</summary>
internal sealed class WriteReport(PeerFieldLimits limits)
{
    /// <summary>The write fills an absent key and leaves a held one alone.</summary>
    public bool OnlyIfAbsent { get; init; }

    /// <summary>Off, the write reports whether the key was held and leaves no count.</summary>
    public bool Counts { get; init; } = true;

    /// <summary>The write replaces a hash only while it holds the tag marker.</summary>
    public bool OnlyIfTagged { get; init; }

    /// <summary>A routed fill reports the marker on an existing winner.</summary>
    public bool DetectTaggedWinner { get; init; }

    public bool Tagged { get; set; }

    public long Version { get; set; }

    /// <summary>Set when a write that is <see cref="OnlyIfAbsent"/> found the key held, or when the replies of a merge prove that it found a hash.</summary>
    public bool Existed { get; set; }

    public IReadOnlyDictionary<string, byte[]?>? Fields { get; private set; }

    /// <summary>Checks the marker during the fill's existing watch. The length condition distinguishes a hash from WRONGTYPE.</summary>
    public (ConditionResult? NoTag, ConditionResult? Hash) WatchWinner(ITransaction transaction, RedisKey key) =>
        DetectTaggedWinner
            ? (transaction.AddCondition(Condition.HashNotExists(key, KnownFieldNames.TagsKey)),
               transaction.AddCondition(Condition.HashLengthLessThan(key, long.MaxValue)))
            : default;

    /// <summary>Only a merge within the limits is carried: a replacement leaves nothing a peer could add its fields to.</summary>
    public void Capture(HashEntry[] entries, HashCacheSetOption setOption)
    {
        if (setOption != HashCacheSetOption.HashReplace || !Counts)
        {
            return;
        }

        var fields = new PeerFieldBytes();
        var bytes = 0;
        foreach (var entry in entries)
        {
            var name = entry.Name.ToString();
            if (name == KnownFieldNames.MetadataKey)
            {
                continue;
            }

            // Measured before it is copied, so a peer's oversized field costs nothing.
            var held = (ReadOnlyMemory<byte>)entry.Value;
            bytes += Encoding.UTF8.GetByteCount(name) + held.Length;
            if (fields.Count == limits.MaxFields || bytes > limits.MaxBytes)
            {
                return;
            }

            // A copy: the entry may lend memory that is reclaimed once the write returns, and the event goes out after it.
            fields[name] = held.ToArray();
        }

        if (fields.Count > 0)
        {
            Fields = fields;
        }
    }
}
