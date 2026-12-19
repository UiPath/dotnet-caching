using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The Redis keys of every version of a router cache: the key its standard key format gives with the version part set, after the prefix the cache's <c>RedisKey</c> puts before it.</summary>
internal sealed class VersionedRedisKeys
{
    private const string Probe = "probe";
    private const string Check = "probe-check";

    private readonly IStandardKeyFormat _format;
    private readonly string[] _names;
    private readonly int _index;
    private readonly StandardKeyParts _parts;
    private readonly string _prefix;
    private readonly ConcurrentDictionary<string, StandardKeyParts> _made = new(StringComparer.Ordinal);
    private readonly StackReservedKeyspace? _reserved;
    private readonly string _cache;

    private VersionedRedisKeys(IStandardKeyFormat format, string[] names, int index, StandardKeyParts parts, string prefix, StackReservedKeyspace? reserved = null, string cache = "")
    {
        _reserved = reserved;
        _cache = cache;
        _format = format;
        _names = names;
        _index = index;
        _parts = parts;
        _prefix = prefix;
        SweepPattern = MasterScanner.EscapeGlob(prefix) + format.Pattern(PartsOf(null));
    }

    /// <summary>The glob over the keys of every version: the prefix, then the format's pattern with the version part unset.</summary>
    public string SweepPattern { get; }

    /// <summary>Checks the format against the router's key and returns the keys of the cache's versions.</summary>
    /// <exception cref="ArgumentException">The format has no version part, the parts set the version or leave the declared order, the own version's key is not the one <paramref name="redisKey"/> gives, or either throws on a probe key.</exception>
    public static VersionedRedisKeys Create(IStandardKeyFormat format, StandardKeyParts parts, string version, Func<string, string> redisKey, string name, string parameterName, StackReservedKeyspace? reserved = null)
    {
        var names = format.Parts.ToArray();
        var index = Array.IndexOf(names, "version");
        if (index < 0)
        {
            throw new ArgumentException($"The StandardKeyFormat of cache '{name}' must declare a 'version' part.", parameterName);
        }

        if (parts != StandardKeyParts.None && (!parts.IsFor(names) || parts[index] is not null))
        {
            throw new ArgumentException($"The Parts of cache '{name}' must follow the format's declared order and leave the version to Version.", parameterName);
        }

        if (!StandardKeyParts.IsValidValue(version))
        {
            throw new ArgumentException($"The version of cache '{name}' must have 1–64 characters from [A-Za-z0-9._-] to stand in its key format.", parameterName);
        }

        // The prefix is what RedisKey puts before the format's key; a second key proves it is the same for every key.
        var probe = new VersionedRedisKeys(format, names, index, parts, string.Empty);
        var prefix = ProbePrefix(probe, version, redisKey, name, parameterName);
        return new VersionedRedisKeys(format, names, index, parts, prefix, reserved, name);
    }

    /// <summary>The glob over the keys of one version: the prefix, then the format's pattern with the version part set.</summary>
    public string PatternOf(string version) => MasterScanner.EscapeGlob(_prefix) + _format.Pattern(PartsOf(version));

    /// <summary>The Redis key of <paramref name="key"/> in <paramref name="version"/>.</summary>
    public string KeyOf(string key, string version)
    {
        // A version seen before costs a lookup only: no delegate is made for it.
        if (!_made.TryGetValue(version, out var parts))
        {
            parts = _made.GetOrAdd(version, PartsOf);
        }

        var formatted = _format.Format(key, parts);
        var redisKey = _prefix.Length == 0 ? formatted : _prefix + formatted;
        return _reserved is null ? redisKey : _reserved.Check(_cache, redisKey);
    }

    /// <summary>Deletes the keys of <paramref name="others"/>, the cache's other live versions, through the library's sweep; a key of the own version, of a dead version or of another cache stays.</summary>
    /// <exception cref="CacheUnavailableException">The library sweep is unavailable.</exception>
    public Task<long> SweepAsync(IVersionSweep? sweep, string[] others, string cacheName, CancellationToken cancellationToken)
    {
        if (sweep is null)
        {
            throw new CacheUnavailableException($"Cache '{cacheName}' cleared its own version. Its other versions were not cleared because the library sweep is unavailable.");
        }

        var live = new HashSet<string>(others, StringComparer.Ordinal);
        return sweep.SweepAsync(SweepPattern, key => _reserved?.Holds(key) != true && VersionOf(key) is { } version && live.Contains(version), cancellationToken);
    }

    /// <summary>The version of a key the cache owns, or null for a key it does not own: the prefix, a parse by the format with every other part the cache's own, and a key that formats back to itself.</summary>
    public string? VersionOf(string redisKey)
    {
        if (!redisKey.StartsWith(_prefix, StringComparison.Ordinal))
        {
            return null;
        }

        var rest = redisKey[_prefix.Length..];
        try
        {
            if (!_format.TryParse(rest, out var caller, out var found) || !found.IsFor(_names) || found[_index] is not { } version || !OtherPartsMatch(found))
            {
                return null;
            }

            return string.Equals(_format.Format(caller, found), rest, StringComparison.Ordinal) ? version : null;
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException)
        {
            // A key the format cannot read or write back is not the cache's.
            return null;
        }
    }

    // The format and RedisKey are the application's: one that throws on the probe keys is named with the cause, not left as a bare error from the router's build.
    private static string ProbePrefix(VersionedRedisKeys probe, string version, Func<string, string> redisKey, string name, string parameterName)
    {
        string? prefix;
        try
        {
            var own = probe.KeyOf(Probe, version);
            var full = redisKey(Probe);
            prefix = full.EndsWith(own, StringComparison.Ordinal) ? full[..^own.Length] : null;
            if (prefix is not null && !string.Equals(prefix + probe.KeyOf(Check, version), redisKey(Check), StringComparison.Ordinal))
            {
                prefix = null;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new ArgumentException($"The StandardKeyFormat or RedisKey of cache '{name}' threw on a probe key while its versioned keys were checked: {ex.Message}", parameterName, ex);
        }

        return prefix ?? throw new ArgumentException($"The StandardKeyFormat of cache '{name}' must give, for its own version and after a fixed prefix, the key RedisKey gives.", parameterName);
    }

    private bool OtherPartsMatch(StandardKeyParts found)
    {
        for (var i = 0; i < _names.Length; i++)
        {
            if (i != _index && found[i] != (_parts == StandardKeyParts.None ? null : _parts[i]))
            {
                return false;
            }
        }

        return true;
    }

    private StandardKeyParts PartsOf(string? version) =>
        new(_names, [.. _names.Select((_, i) => i == _index ? version : PartAt(i))]);

    private string? PartAt(int index) => _parts == StandardKeyParts.None ? null : _parts[index];
}
