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
    private readonly byte[]? _taggedPrefix;
    private readonly byte[] _rawStatePrefix;
    private readonly string[] _ownedLibraryPrefixes;
    private readonly MaintainerKeys? _maintainer;
    private readonly MaintainerKeys? _applicationMaintainer;
    private readonly KeyComposer? _composer;
    private readonly Func<string, RedisType, bool>? _claimedByCache;

    public InstanceSide(MoveViews views, RecordSide side, MoveKeyNames names, SideCapabilities capabilities, IEnumerable<string> ownedLibraryPrefixes, MaintainerKeys? maintainer = null, Func<string, RedisType, bool>? claimedByCache = null, KeyComposer? composer = null, MaintainerKeys? applicationMaintainer = null)
    {
        _composer = composer;
        _applicationMaintainer = side == RecordSide.Src ? applicationMaintainer : null;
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
        _taggedPrefix = prefix.Length != 0 && prefix.AsSpan().IndexOfAny('{', '}') < 0 ? Encoding.UTF8.GetBytes("{" + prefix) : null;
        _rawStatePrefix = Encoding.UTF8.GetBytes(names.LibraryPrefix + MoveKeyNames.Keyspace + ":{");
        InventoryScopes = ScopesOf(side, prefix, _rawStatePrefix);
    }

    /// <summary>The data view of this side. It takes logical keys and adds the connection prefix itself.</summary>
    public IDatabase Database => _views.Prefixed(_side);

    public string LibraryPrefix => _names.LibraryPrefix;

    /// <summary>The side's connection prefix, which every physical key carries before its logical name.</summary>
    public string ConnectionPrefix => _prefix;

    /// <summary>Whether this side is the move's destination, the instance the router's library connection is on.</summary>
    public bool IsDestination => _side == RecordSide.Dst;

    /// <summary>
    /// The slices an inventory of this side reads. A side with a connection prefix reads only the keys under it, in the form the connection writes them
    /// and in the form that wraps the prefix in a hash tag (<c>{prefix...}</c>), plus on the source the move's state records, which sit outside the
    /// prefix. Keys outside every slice are another application's and are never read. A side with no connection prefix has nothing to scope to and reads every key.
    /// </summary>
    public IReadOnlyList<InventoryScope> InventoryScopes { get; }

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
            if (_composer.OwnsKey(logical, _ownedLibraryPrefixes[index]))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Whether the key has the name of a raw state record of this library on the source, whatever its Redis type, so a state record of the wrong type is told from a foreign key.</summary>
    public bool IsRawStateName(RedisKey physical) => RawRecordName(physical) is { } name && name.EndsWith("}:state", StringComparison.Ordinal);

    /// <summary>Whether the key, given without the connection prefix, names a raw record of the move on the source once the prefix is put back: a state, a dry run report or a version record. A prefix that is the library's own puts such names under it.</summary>
    public bool IsRawRecordKey(string key) =>
        _side == RecordSide.Src && Encoding.UTF8.GetBytes(_prefix + key) is var physical && physical.AsSpan().StartsWith(_rawStatePrefix) && IsRawRecordName(physical);

    /// <summary>Whether keys under <paramref name="prefix"/> could be raw records of the move on the source, or the reverse.</summary>
    public bool PrefixMeetsRawRecords(string prefix)
    {
        if (_side != RecordSide.Src)
        {
            return false;
        }

        var physical = Encoding.UTF8.GetBytes(_prefix + prefix);
        return physical.AsSpan().StartsWith(_rawStatePrefix) || _rawStatePrefix.AsSpan().StartsWith(physical);
    }

    /// <summary>The physical names an allowed key can take on this side: with the connection prefix, and for a prefix with no brace also wrapped with it in a hash tag.</summary>
    public IEnumerable<byte[]> PhysicalForms(string key)
    {
        yield return Encoding.UTF8.GetBytes(_prefix + key);
        if (_prefix.Length != 0 && _prefix.AsSpan().IndexOfAny('{', '}') < 0)
        {
            yield return Encoding.UTF8.GetBytes("{" + _prefix + key + "}");
        }
    }

    public string? RawStateGroup(RedisKey physical) =>
        RawRecordName(physical) is { } name ? InstanceKeyRegistration.StateGroup(LibraryPrefix, name) : null;

    /// <summary>The group of a dry run report the in-place move keeps beside its state on the source, or null.</summary>
    public string? RawDryRunGroup(RedisKey physical) =>
        RawRecordName(physical) is { } name
            ? InstanceKeyRegistration.DryRunGroup(LibraryPrefix, name) ?? InstanceKeyRegistration.ReverseDryRunGroup(LibraryPrefix, name)
            : null;

    /// <summary>The group of the allowed-keys record of a move, or null.</summary>
    public string? RawAllowedKeysGroup(RedisKey physical) =>
        RawRecordName(physical) is { } name ? InstanceKeyRegistration.AllowedKeysGroup(LibraryPrefix, name) : null;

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

    /// <summary>Whether an earlier slice than <paramref name="index"/> already reads the key, so a key two slices match is read once.</summary>
    public bool ReadByEarlierScope(int index, RedisKey physical)
    {
        ReadOnlySpan<byte> raw = (byte[]?)physical;
        for (var earlier = 0; earlier < index; earlier++)
        {
            if (raw.StartsWith(InventoryScopes[earlier].Prefix))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The bytes of a key under this side's connection prefix, or in the hash-tagged form of it whose tag wraps the whole key, without the prefix: what an operator's allowed key is compared with. Null for any other key.</summary>
    public byte[]? ScopedName(RedisKey physical)
    {
        if ((byte[]?)physical is not { } raw)
        {
            return null;
        }

        if (raw.AsSpan().StartsWith(_connectionPrefix) && raw.Length > _connectionPrefix.Length)
        {
            return raw[_connectionPrefix.Length..];
        }

        var tagged = Encoding.UTF8.GetBytes("{" + _prefix);
        return _prefix.Length != 0 && _prefix.AsSpan().IndexOfAny('{', '}') < 0 && WrapsWholeKey(raw) && raw.AsSpan().StartsWith(tagged) && raw.Length > tagged.Length + 1
            ? raw[tagged.Length..^1]
            : null;
    }
    /// <summary>The bytes <see cref="ScopedName"/> gives, as a slice of <paramref name="raw"/> with nothing allocated; false for a key outside both forms.</summary>
    public bool TryGetScopedName(ReadOnlySpan<byte> raw, out ReadOnlySpan<byte> scoped)
    {
        if (raw.StartsWith(_connectionPrefix) && raw.Length > _connectionPrefix.Length)
        {
            scoped = raw[_connectionPrefix.Length..];
            return true;
        }

        if (_taggedPrefix is { } tagged && raw.Length > tagged.Length + 1 && raw.StartsWith(tagged) && raw[^1] == (byte)'}' && raw.IndexOf((byte)'}') == raw.Length - 1)
        {
            scoped = raw[tagged.Length..^1];
            return true;
        }

        scoped = default;
        return false;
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

    private static InventoryScope[] ScopesOf(RecordSide side, string prefix, byte[] rawStatePrefix)
    {
        if (prefix.Length == 0)
        {
            return [new InventoryScope("*", [])];
        }

        var scopes = new List<InventoryScope> { new(KeyComposer.EscapeGlob(prefix) + "*", Encoding.UTF8.GetBytes(prefix)) };
        if (prefix.AsSpan().IndexOfAny('{', '}') < 0)
        {
            // The form a sharded key takes when the whole name is the hash tag. With a brace in the prefix it cannot be told apart from the first form.
            scopes.Add(new InventoryScope("{" + KeyComposer.EscapeGlob(prefix) + "*", Encoding.UTF8.GetBytes("{" + prefix), WrapsWholeKey));
        }

        if (side == RecordSide.Src)
        {
            // The in-place move keeps its state records beside the data, outside the connection prefix.
            scopes.Add(new InventoryScope(KeyComposer.EscapeGlob(Encoding.UTF8.GetString(rawStatePrefix)) + "*", rawStatePrefix, IsRawRecordName));
        }

        return [.. scopes];
    }

    // The hash tag is the whole key: it opens the key, and the first closing brace closes it.
    private static bool WrapsWholeKey(byte[] key) => key.Length > 2 && key[0] == (byte)'{' && key[^1] == (byte)'}' && Array.IndexOf(key, (byte)'}') == key.Length - 1;

    // The record names the move keeps on the source outside the prefix: a state, a dry run report or a version record. A group name is not checked here, so a malformed one is still read and counted invalid.
    private static bool IsRawRecordName(byte[] key)
    {
        if (!Utf8.IsValid(key))
        {
            return false;
        }

        var text = Encoding.UTF8.GetString(key);
        return text.EndsWith("}:state", StringComparison.Ordinal) ||
            text.EndsWith("}:dry", StringComparison.Ordinal) || text.EndsWith("}:dry:rev", StringComparison.Ordinal) || text.EndsWith("}:allowed", StringComparison.Ordinal) ||
            text.Contains("}:vers:", StringComparison.Ordinal) || text.Contains("}:vers-anchor:", StringComparison.Ordinal) || text.Contains("}:vers-seed:", StringComparison.Ordinal);
    }

    private bool IsMaintainerKey(string logical)
    {
        // The lock of the application's own maintainer is a name of the library on a source too, whichever maintainer sweeps it now.
        var named = (_maintainer is { Active: true } keys && (logical == keys.LockKey || keys.IsQuarantineKey(logical, _prefix))) ||
            (_applicationMaintainer is { Active: true } application && logical == application.LockKey);

        // A scan does not know the Redis type, and a cache of either kind a move supports may own the name, so a claim under any of them keeps the key as data.
        return named && !(_claimedByCache is { } claimed && (claimed(logical, RedisType.String) || claimed(logical, RedisType.Hash)));
    }

    // A move record name of this library on the source, outside the connection prefix.
    private string? RawRecordName(RedisKey physical)
    {
        ReadOnlySpan<byte> key = (byte[]?)physical;
        return _side == RecordSide.Src && key.StartsWith(_rawStatePrefix) && Utf8.IsValid(key) ? Encoding.UTF8.GetString(key) : null;
    }

    /// <summary>One slice of the server's keys that an inventory of this side reads: a SCAN pattern, the bytes every key of it starts with, and a test of the keys the pattern is too wide for.</summary>
    internal readonly record struct InventoryScope(string Glob, byte[] Prefix, Func<byte[], bool>? Accepts = null);
}
