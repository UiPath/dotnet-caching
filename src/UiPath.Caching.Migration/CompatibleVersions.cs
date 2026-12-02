using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The compat set of a key move cache: the own version and every listed member share the standard key at the first member’s durable root.</summary>
internal static class CompatibleVersions
{
    /// <summary>The version that names the standard keys of <paramref name="version"/>: the first member for the own version and each member until durable anchors are read, the version itself otherwise.</summary>
    /// <param name="version">The own version from the parts, or null for standard keys that carry none.</param>
    /// <exception cref="InvalidOperationException">The set is empty, repeats a version, lists the own one, holds a value outside the part rule, or the standard keys carry no version.</exception>
    public static Func<string, string> NameOf(KeyMoveCacheRegistration cache, string? version)
    {
        if (cache.CompatibleWith is not { } members)
        {
            return static v => v;
        }

        if (version is null)
        {
            throw new InvalidOperationException($"The CompatibleWith of '{cache.Name}' needs standard keys that carry a version.");
        }

        if (members.Count == 0)
        {
            throw new InvalidOperationException($"The CompatibleWith of '{cache.Name}' is empty; leave it unset for no compat set.");
        }

        var set = new HashSet<string>(StringComparer.Ordinal) { version };
        foreach (var member in members)
        {
            if (!StandardKeyParts.IsValidValue(member))
            {
                throw new InvalidOperationException($"The CompatibleWith of '{cache.Name}' holds a version that is not 1–64 characters from [A-Za-z0-9._-].");
            }

            if (!set.Add(member))
            {
                throw new InvalidOperationException($"The CompatibleWith of '{cache.Name}' lists '{member}' twice or lists the own version.");
            }
        }

        var anchor = members[0];
        return v => set.Contains(v) ? anchor : v;
    }
}
