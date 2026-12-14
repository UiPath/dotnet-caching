using System.Globalization;
using System.Reflection;
using System.Text;

namespace UiPath.Caching.Migration;

/// <summary>Refuses to start beside a library package of another version: this package calls their internals.</summary>
internal static class LibraryVersions
{
    private const string PackageSeparator = ", ";

    private static readonly CompositeFormat Mismatch = CompositeFormat.Parse(
        "UiPath.Caching.Migration {0} needs every UiPath.Caching package at {0}, but loaded {1}. Update every UiPath.Caching package to the same version.");

    private static readonly AsyncLocal<string?> OwnOverride = new();

    /// <summary>The library packages whose internals this package calls.</summary>
    internal static IReadOnlyList<Assembly> Libraries { get; } = [typeof(RedisCacheOptions).Assembly, typeof(QueueCacheFactory).Assembly];

    public static void Verify() =>
        Verify(OwnOverride.Value ?? VersionOf(typeof(LibraryVersions).Assembly), Libraries.Select(static library => (library.GetName().Name!, VersionOf(library))));

    /// <exception cref="InvalidOperationException">A loaded version is known and differs from a known own version.</exception>
    internal static void Verify(string? own, IEnumerable<(string Package, string? Loaded)> libraries)
    {
        if (own is null)
        {
            return;
        }

        var mismatches = libraries
            .Where(library => library.Loaded is not null && !string.Equals(own, library.Loaded, StringComparison.Ordinal))
            .Select(static library => $"{library.Package} {library.Loaded}")
            .ToList();
        if (mismatches.Count > 0)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, Mismatch, own, string.Join(PackageSeparator, mismatches)));
        }
    }

    /// <summary>Checks the current flow as if this package had the given version, until disposed.</summary>
    internal static IDisposable PretendOwnVersion(string own)
    {
        OwnOverride.Value = own;
        return new OverrideScope();
    }

    /// <summary>The package version in an informational version: the part before the build metadata.</summary>
    internal static string? Package(string? informationalVersion) => informationalVersion?.Split('+')[0];

    internal static string? VersionOf(Assembly assembly) => Package(assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion);

    private sealed class OverrideScope : IDisposable
    {
        public void Dispose() => OwnOverride.Value = null;
    }
}
