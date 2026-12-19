using System.Text;
using System.Text.Unicode;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One instance's logical data view, physical scans and same-slot records.</summary>
internal sealed class InstanceSide
{
    private readonly MoveViews _views;
    private readonly RecordSide _side;
    private readonly MoveKeyNames _names;
    private readonly SideCapabilities _capabilities;
    private readonly string _prefix;
    private readonly byte[] _connectionPrefix;
    private readonly byte[] _rawStatePrefix;
    private readonly string[] _ownedLibraryPrefixes;
    private readonly MaintainerKeys? _maintainer;
    private readonly Func<string, RedisType, bool>? _claimedByCache;

    public InstanceSide(MoveViews views, RecordSide side, MoveKeyNames names, SideCapabilities capabilities, IEnumerable<string> ownedLibraryPrefixes, MaintainerKeys? maintainer = null, Func<string, RedisType, bool>? claimedByCache = null)
    {
        _maintainer = maintainer;
        _claimedByCache = claimedByCache;
        var prefix = views.Prefix(side);
        if (!string.Equals(names.ConnectorPrefix, prefix, StringComparison.Ordinal))
        {
            throw new ArgumentException("The key names must use the side's connection prefix.", nameof(names));
        }

        if (capabilities.SlotEnforced && !names.Cluster)
        {
            throw new ArgumentException("The key names must place records in cluster slots when the side enforces them.", nameof(names));
        }

        ArgumentNullException.ThrowIfNull(ownedLibraryPrefixes);
        _ownedLibraryPrefixes = [.. ownedLibraryPrefixes];
        if (Array.Exists(_ownedLibraryPrefixes, string.IsNullOrEmpty))
        {
            throw new ArgumentException("Owned library prefixes must be non-empty.", nameof(ownedLibraryPrefixes));
        }

        _views = views;
        _side = side;
        _names = names;
        _capabilities = capabilities;
        _prefix = prefix;
        _connectionPrefix = Encoding.UTF8.GetBytes(prefix);
        _rawStatePrefix = Encoding.UTF8.GetBytes(names.LibraryPrefix + MoveKeyNames.Keyspace + ":{");
    }

    /// <summary>The data view of this side. It takes logical keys and adds the connection prefix itself.</summary>
    public IDatabase Database => _views.Prefixed(_side);

    public string LibraryPrefix => _names.LibraryPrefix;

    /// <summary>The side's connection prefix, which every physical key carries before its logical name.</summary>
    public string ConnectionPrefix => _prefix;

    /// <summary>Whether this side is the move's destination, the instance the router's library connection is on.</summary>
    public bool IsDestination => _side == RecordSide.Dst;

    /// <summary>The physical key of a logical key, with the side's connection prefix. Use it for raw scans and raw commands, never with <see cref="Database"/>.</summary>
    public RedisKey ToPhysical(string logical) => _prefix.Length == 0 ? logical : _prefix + logical;

    /// <summary>Returns an owned data key whose physical name round trips exactly. The lock and the quarantine hashes of the stream maintainer that sweeps this side are not data, unless a cache claims the key, as the inventory decides.</summary>
    public bool TryGetOwnedLogicalKey(RedisKey physical, [NotNullWhen(true)] out string? logical)
    {
        logical = null;
        if (!TryGetLogicalKey(physical, out var candidate) || !IsOwnedLogicalKey(candidate) || IsMaintainerKey(candidate))
        {
            return false;
        }

        logical = candidate;
        return true;
    }

    public bool IsOwnedLogicalKey(string logical)
    {
        if (ReservedKeys.IsReserved(_names.LibraryPrefix, logical))
        {
            return false;
        }

        for (var index = 0; index < _ownedLibraryPrefixes.Length; index++)
        {
            if (logical.StartsWith(_ownedLibraryPrefixes[index], StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    public string? RawStateGroup(RedisKey physical) =>
        RawRecordName(physical) is { } name ? InstanceKeyRegistration.StateGroup(LibraryPrefix, name) : null;

    /// <summary>The group of a dry run report the in-place move keeps beside its state on the source, or null.</summary>
    public string? RawDryRunGroup(RedisKey physical) =>
        RawRecordName(physical) is { } name
            ? InstanceKeyRegistration.DryRunGroup(LibraryPrefix, name) ?? InstanceKeyRegistration.ReverseDryRunGroup(LibraryPrefix, name)
            : null;

    /// <summary>The group of a version record an in-place node with a versioned cache keeps beside the state on the source, or null.</summary>
    public string? RawVersionRecordGroup(RedisKey physical, RedisType type) =>
        RawRecordName(physical) is { } name ? InstanceKeyRegistration.VersionRecordGroup(LibraryPrefix, name, type) : null;

    public bool TryGetLogicalKey(RedisKey physical, [NotNullWhen(true)] out string? logical)
    {
        logical = null;
        ReadOnlySpan<byte> raw = (byte[]?)physical;
        if (!raw.StartsWith(_connectionPrefix) || raw.Length == _connectionPrefix.Length)
        {
            return false;
        }

        // A valid UTF-8 suffix encodes back to the same bytes when the connection restores the prefix.
        var suffix = raw[_connectionPrefix.Length..];
        if (!Utf8.IsValid(suffix))
        {
            return false;
        }

        logical = Encoding.UTF8.GetString(suffix);
        return true;
    }

    /// <summary>Scans a logical pattern and returns physical keys for ownership classification.</summary>
    public Task<SideScanPage> ScanPageAsync(IServer primary, MoveScan scan, string cursor, int count, CancellationToken cancellationToken) =>
        _capabilities.ScanPageAsync(primary, _views.Raw(_side), scan with { Pattern = _views.ScanPattern(_side, scan.Pattern) }, cursor, count, cancellationToken);

    /// <summary>The scan of every instance marker record on this side.</summary>
    public MoveScan MarkerScan() => new(_names.InstanceMarkerPattern(), KeyMoveKind.String);

    /// <summary>Returns the owned data key whose marker record is <paramref name="physical"/>.</summary>
    public bool TryGetMarkedKey(RedisKey physical, [NotNullWhen(true)] out string? logical)
    {
        logical = TryGetLogicalKey(physical, out var name) && _names.InstanceMarkedKey(name) is { } key && IsOwnedLogicalKey(key) ? key : null;
        return logical is not null;
    }

    /// <summary>The record names of a data key, as logical names for <see cref="Database"/>.</summary>
    public InstanceKeyRecords Records(string group, string logical) => _names.InstanceRecords(_side, group, logical);

    /// <summary>The staging name of a data key, as a logical name for <see cref="Database"/>.</summary>
    public RedisKey Staging(string logical, string nonce) => _names.InstanceStaging(_side, logical, nonce);

    private bool IsMaintainerKey(string logical)
    {
        if (_maintainer is not { } keys)
        {
            return false;
        }

        // A scan does not know the Redis type, and a cache of either kind a move supports may own the name, so a claim under any of them keeps the key as data.
        return (logical == keys.LockKey || keys.IsQuarantineKey(logical, _prefix)) && !(_claimedByCache is { } claimed && (claimed(logical, RedisType.String) || claimed(logical, RedisType.Hash)));
    }

    // A move record name of this library on the source, outside the connection prefix.
    private string? RawRecordName(RedisKey physical)
    {
        ReadOnlySpan<byte> key = (byte[]?)physical;
        return _side == RecordSide.Src && key.StartsWith(_rawStatePrefix) && Utf8.IsValid(key) ? Encoding.UTF8.GetString(key) : null;
    }
}
