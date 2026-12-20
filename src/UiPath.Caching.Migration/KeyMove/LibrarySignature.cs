using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A hash of the library caches a node registers for a group: for each, its group, name, every physical form of the head its keys start with, and whether the format wraps names. Nodes that agree on the names but not on the prefixes get different signatures.</summary>
internal static class LibrarySignature
{
    /// <summary>The signature of the group's library caches; empty when it has none.</summary>
    public static string Of(IEnumerable<KeyMoveCache> caches, string group)
    {
        var entries = caches.Where(c => c.Group == group && c.Library is not null)
            .Select(c => string.Join('\n', [c.Group, c.Name, .. c.Library!.HeadForms, c.Library.Wrapped ? "wrapped" : "plain"]))
            .Order(StringComparer.Ordinal)
            .ToArray();
        return entries.Length == 0 ? string.Empty : Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\u0001', entries))))[..32].ToLowerInvariant();
    }
}
