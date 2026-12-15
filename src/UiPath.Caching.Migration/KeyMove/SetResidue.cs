using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The sets one side of a group's set caches still holds, with the member count of each, read from the masters.</summary>
internal sealed class SetResidue
{
    public static readonly SetResidue None = new([]);

    public SetResidue(IReadOnlyList<(string Key, long Members)> sets)
    {
        Sets = [.. sets.OrderBy(s => s.Key, StringComparer.Ordinal)];
        Members = Sets.Sum(s => s.Members);
        Digest = Sets.Count == 0 ? string.Empty : $"{Sets.Count}:{Members}:{Hash(Sets)}";
    }

    public IReadOnlyList<(string Key, long Members)> Sets { get; }

    public long Members { get; }

    public bool IsEmpty => Sets.Count == 0;

    /// <summary>The set and member counts and a hash of every set with its count, which an approved discard is bound to.</summary>
    public string Digest { get; }

    public override string ToString() => string.Create(CultureInfo.InvariantCulture, $"sets={Sets.Count},members={Members}");

    private static string Hash(IReadOnlyList<(string Key, long Members)> sets)
    {
        var text = new StringBuilder();
        foreach (var (key, members) in sets)
        {
            text.Append(key).Append('\t').Append(members.ToString(CultureInfo.InvariantCulture)).Append('\n');
        }

        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text.ToString())), 0, 8).ToLowerInvariant();
    }
}
