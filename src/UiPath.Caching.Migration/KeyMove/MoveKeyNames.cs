using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Names of a move's fences, control records and staging keys: logical names, physical slots, so each name lands in its data key's slot.</summary>
internal sealed class MoveKeyNames
{
    public const string Keyspace = "mg";

    public const string ClaimKeyspace = "mx";

    internal const string WriteDeadlineSuffix = "}:state:write-deadline:";

    private const string KeyRecordStart = "key:";
    private const string MarkerSuffix = ":marker";
    private const string VersionsInfix = "vers";
    private const string VersionAnchorsInfix = "vers-anchor";
    private const string VersionSeedInfix = "vers-seed";
    private const string ClearLockInfix = "clrlock";

    private static readonly char[] ForbiddenNameCharacters = ['+', '@', '=', '{', '}'];

    private readonly int? _prefixSlot;

    public MoveKeyNames(string connectorPrefix, string libraryPrefix, bool cluster)
    {
        ConnectorPrefix = connectorPrefix ?? throw new ArgumentNullException(nameof(connectorPrefix));
        LibraryPrefix = libraryPrefix ?? throw new ArgumentNullException(nameof(libraryPrefix));
        if (!RedisHashTag.ContainsNoBraces(libraryPrefix))
        {
            throw new ArgumentException($"The library key prefix '{libraryPrefix}' may not hold a brace: it comes before the slot tag of every name.", nameof(libraryPrefix));
        }

        Cluster = cluster;
        if (cluster && PrefixTag(connectorPrefix))
        {
            _prefixSlot = HashSlot.Of(connectorPrefix);
        }
    }

    public string ConnectorPrefix { get; }

    public string LibraryPrefix { get; }

    public bool Cluster { get; }

    /// <summary>The one slot a tagged connector prefix puts every key of the application in, on a cluster; null otherwise.</summary>
    public int? PrefixSlot => _prefixSlot;

    /// <summary>The record that shows whether the server lost writes; one per server, in the slot of the state and the controls under a tagged prefix.</summary>
    public RedisKey Mark => MarkOf(LibraryPrefix);

    public bool NeedsContractSlotIndex => Cluster && !_prefixSlot.HasValue;

    public int FixedContractSlot => _prefixSlot ?? 0;

    /// <summary>Group and cache names may not hold the characters the names and gate fields are built with.</summary>
    public static void ValidateName(string name, string paramName)
    {
        if (!IsValidName(name))
        {
            throw new ArgumentException($"'{name}' cannot take part in a move: a name must be non-empty and hold none of + @ = {{ }}.", paramName);
        }
    }

    public static bool IsValidName(ReadOnlySpan<char> name) => !name.IsEmpty && name.IndexOfAny(ForbiddenNameCharacters) < 0;

    /// <summary>A key text may not hold an empty brace pair, nor, on a cluster, an unmatched brace.</summary>
    public static bool IsValidKeyText(string key, bool cluster)
    {
        if (key.Contains("{}", StringComparison.Ordinal))
        {
            return false;
        }

        if (!cluster)
        {
            return true;
        }

        var depth = 0;
        foreach (var c in key)
        {
            if (c == '{')
            {
                depth++;
            }
            else if (c == '}' && --depth < 0)
            {
                return false;
            }
        }

        return depth == 0;
    }

    public static RedisKey WriteDeadline(RedisKey state) => state.Append(":write-deadline:" + MoveScripts.NewNonce());

    /// <summary>The slot of the physical key.</summary>
    public int SlotOf(string logicalKey) => HashSlot.Of(ConnectorPrefix, logicalKey);

    /// <summary>The positions of the keys by slot, for commands of many keys; null when one slot holds them all or the server does not keep slots apart.</summary>
    public int[][]? SlotGroups(string[] logicalKeys)
    {
        if (!Cluster || _prefixSlot.HasValue || logicalKeys.Length < 2)
        {
            return null;
        }

        var groups = new Dictionary<int, List<int>>();
        for (var i = 0; i < logicalKeys.Length; i++)
        {
            var slot = SlotOf(logicalKeys[i]);
            if (!groups.TryGetValue(slot, out var group))
            {
                groups[slot] = group = [];
            }

            group.Add(i);
        }

        return groups.Count == 1 ? null : [.. groups.Values.Select(group => group.ToArray())];
    }

    /// <summary>G(K): the forward fence, in the standard key's slot.</summary>
    public RedisKey ForwardFence(string standardKey) => SameSlot(standardKey, Keyspace + ":" + standardKey);

    /// <summary>GL(K): the reverse fence, in the in-place key's slot.</summary>
    public RedisKey ReverseFence(string inPlaceKey) => InSlotOf(inPlaceKey, "l:" + ShortHash(inPlaceKey));

    /// <summary>The staging key of a forward hash promotion, in the standard key's slot.</summary>
    public RedisKey ForwardStaging(string standardKey, string nonce) => SameSlot(standardKey, standardKey + ":stg:" + nonce);

    /// <summary>The staging key of a reverse hash promotion, in the in-place key's slot.</summary>
    public RedisKey ReverseStaging(string inPlaceKey, string nonce) => InSlotOf(inPlaceKey, "s:" + nonce);

    /// <summary>The logical record names of a data key on one side, all in the data key's slot.</summary>
    public InstanceKeyRecords InstanceRecords(RecordSide side, string group, string dataKey)
    {
        var perKey = InSlotOf(dataKey, KeyRecordStart + dataKey);
        var fence = InstanceFence(side, dataKey);
        var effect = new CheckedMoveKeys(ControlFor(group, dataKey), fence, dataKey, perKey.Append(MarkerSuffix), perKey.Append(":tokens"));
        return new InstanceKeyRecords(effect, perKey.Append(":peer-witnesses"));
    }

    /// <summary>The logical staging name of a data key on one side, in the data key's slot.</summary>
    public RedisKey InstanceStaging(RecordSide side, string dataKey, string nonce)
    {
        if (!IsNonce(nonce))
        {
            throw new ArgumentException("The staging nonce must contain 32 lowercase hexadecimal characters.", nameof(nonce));
        }

        return side == RecordSide.Dst && RedisHashTag.HasValidTag(dataKey)
            ? ForwardStaging(dataKey, nonce)
            : ReverseStaging(dataKey, nonce);
    }

    /// <summary>The state hash of the group, tagged by the group name so it sits in one slot.</summary>
    public RedisKey State(string group)
    {
        ValidateName(group, nameof(group));
        return $"{LibraryPrefix}{Keyspace}:{{{group}}}:state";
    }

    public RedisKey ContractJournal(string group) => State(group).Append(":contract");

    public RedisKey ContractJournal(string group, RedisKey data) =>
        ContractJournalAt(group, SlotOfContractKey(data));

    public RedisKey ContractJournalAt(string group, int slot) =>
        Cluster ? Control(group, slot).Append(":contract") : ContractJournal(group);

    public RedisKey ContractTokens(string group) => State(group).Append(":tokens");

    public RedisKey ContractTokens(string group, RedisKey data) =>
        ContractTokensAt(group, SlotOfContractKey(data));

    public RedisKey ContractTokensAt(string group, int slot) =>
        Cluster ? Control(group, slot).Append(":tokens") : ContractTokens(group);

    public RedisKey ContractSlotIndex(string group) => State(group).Append(":contract-slots");

    public int SlotOfContractKey(RedisKey data) => Cluster ? _prefixSlot ?? HashSlot.Of(((byte[]?)data.Prepend(ConnectorPrefix))!) : 0;

    public string ContractPattern(string group, string suffix)
    {
        ValidateName(group, nameof(group));
        return $"{KeyComposer.EscapeGlob(LibraryPrefix + Keyspace)}:{{*}}:ctl:{KeyComposer.EscapeGlob(group)}:{suffix}";
    }

    /// <summary>The stored dry run report of the group in one direction (<c>fwd</c> or <c>rev</c>), in the slot of its state hash.</summary>
    public RedisKey DryRun(string group, string direction = "fwd")
    {
        ValidateName(group, nameof(group));
        return direction switch
        {
            "fwd" => $"{LibraryPrefix}{Keyspace}:{{{group}}}:dry",
            "rev" => $"{LibraryPrefix}{Keyspace}:{{{group}}}:dry:rev",
            _ => throw new ArgumentException($"'{direction}' is not a direction: use fwd or rev.", nameof(direction)),
        };
    }

    /// <summary>The allowed keys the group's move started with, written once at the start on both instances and never changed or synced; in the slot of the state hash.</summary>
    public RedisKey AllowedKeys(string group)
    {
        ValidateName(group, nameof(group));
        return $"{LibraryPrefix}{Keyspace}:{{{group}}}:allowed";
    }

    /// <summary>The leader lease of the group, in the slot of its state hash.</summary>
    public RedisKey Lead(string group)
    {
        ValidateName(group, nameof(group));
        return $"{LibraryPrefix}{Keyspace}:{{{group}}}:lead";
    }

    /// <summary>The lease of one scan unit of the mover, tagged by the group and the unit so it, the cursor and the pass record share a slot.</summary>
    public RedisKey UnitLease(string group, string unit) => $"{UnitPrefix(group, unit)}:lease";

    /// <summary>The cursor of a unit's pass in one direction of one move.</summary>
    public RedisKey UnitCursor(string group, string unit, string direction, long moveId) => $"{UnitPrefix(group, unit)}:cur:{direction}:{moveId}";

    /// <summary>The record of a unit's last finished pass in one direction of one move: the Unix time in milliseconds at which that pass started.</summary>
    public RedisKey UnitPass(string group, string unit, string direction, long moveId) => $"{UnitPrefix(group, unit)}:pass:{direction}:{moveId}";

    /// <summary>The key whose life paces the passes of a unit: set when a pass starts, and a pass does not start while it lives.</summary>
    public RedisKey UnitPace(string group, string unit, string direction, long moveId) => $"{UnitPrefix(group, unit)}:pace:{direction}:{moveId}";

    /// <summary>The progress counters of the group's move, in the slot of its state hash.</summary>
    public RedisKey Progress(string group)
    {
        ValidateName(group, nameof(group));
        return $"{LibraryPrefix}{Keyspace}:{{{group}}}:prog";
    }

    /// <summary>The durable version set of a versioned cache: each version with the Unix time in milliseconds it was last seen, in the slot of the group's state hash.</summary>
    public RedisKey Versions(string group, string cacheId) =>
        GroupCacheKey(group, cacheId, VersionsInfix);

    /// <summary>The durable standard-key anchor of each version of a cache, in the slot of its version set.</summary>
    public RedisKey VersionAnchors(string group, string cacheId) =>
        GroupCacheKey(group, cacheId, VersionAnchorsInfix);

    /// <summary>The previous version last seeded into <see cref="Versions"/>, so a pruned previous version is not seeded again; under its own prefix, so no cache name ends on it.</summary>
    public RedisKey VersionSeed(string group, string cacheId) =>
        GroupCacheKey(group, cacheId, VersionSeedInfix);

    /// <summary>The lock of one Clear at a time for a cache, in the slot of the group's state hash.</summary>
    public RedisKey ClearLock(string group, string cacheId) =>
        GroupCacheKey(group, cacheId, ClearLockInfix);

    /// <summary>The field of the supersession marker of an in-place key in the control record of its standard key's slot: <c>sm:</c> and the key's physical text.</summary>
    public string MarkerField(string inPlaceKey) => "sm:" + ConnectorPrefix + inPlaceKey;

    /// <summary>The control record of <paramref name="group"/> in the slot of <paramref name="dataKey"/>.</summary>
    public RedisKey ControlFor(string group, string dataKey) => Control(group, SlotOf(dataKey));

    /// <summary>The control record of <paramref name="group"/> in a slot of the slot set.</summary>
    public RedisKey Control(string group, int slot)
    {
        ValidateName(group, nameof(group));
        return Cluster ? $"{LibraryPrefix}{Keyspace}:{{{SlotTags.For(_prefixSlot ?? slot)}}}:ctl:{group}" : $"{LibraryPrefix}{Keyspace}:ctl:{group}";
    }

    /// <summary>The short-lived key a durability probe writes in <paramref name="slot"/>, so it lands on the primary that owns that slot.</summary>
    public RedisKey DurabilityProbe(string group, int slot)
    {
        ValidateName(group, nameof(group));
        return Cluster ? $"{LibraryPrefix}{Keyspace}:{{{SlotTags.For(slot)}}}:durable:{group}" : $"{LibraryPrefix}{Keyspace}:durable:{group}";
    }

    /// <summary>The slots that hold the group's control records: one under a tagged prefix or without a cluster, otherwise every slot.</summary>
    public IReadOnlyList<int> SlotSet()
    {
        if (!Cluster)
        {
            return [0];
        }

        if (_prefixSlot is { } only)
        {
            return [only];
        }

        var all = new int[HashSlot.Count];
        for (var i = 0; i < all.Length; i++)
        {
            all[i] = i;
        }

        return all;
    }

    /// <summary>The control records of the group, one per slot of <see cref="SlotSet"/>.</summary>
    public IReadOnlyList<(int Slot, RedisKey Key)> ControlRecords(string group) =>
        [.. SlotSet().Select(slot => (slot, Control(group, slot)))];

    /// <summary>The app's claim key: the library prefix, <c>mx</c> and a tag of the lowercased app name; with the prefix <c>{app}:</c> it is <c>{app}:mx:{{app}}</c>.</summary>
    public string Claim(string app)
    {
        var name = app.ToLowerInvariant();
        if (!ClaimGrammar.ValidGroup(name))
        {
            throw new ArgumentException($"The app name '{app}' cannot hold a claim: it must be 1 to 200 of letters, digits and . _ : > @ + -.", nameof(app));
        }

        return $"{LibraryPrefix}{ClaimKeyspace}:{{{name}}}";
    }

    // Both baselines share the Dst claim hash slot, so a Src failover cannot lose the Src baseline.
    public string Baseline(string app, string kind) => $"{Claim(app)}:gen:{kind}";

    public string ReplicaMode(string app, string kind) => $"{Claim(app)}:replicas:{kind}";

    internal static string MarkOf(string libraryPrefix) => $"{libraryPrefix}{Keyspace}:mark";

    internal static bool IsNonce(ReadOnlySpan<char> hex)
    {
        if (hex.Length != 32)
        {
            return false;
        }

        for (var index = 0; index < hex.Length; index++)
        {
            if (!char.IsAsciiHexDigitLower(hex[index]))
            {
                return false;
            }
        }

        return true;
    }

    internal RedisKey InstanceEnrollment(string group, RecordSide side) =>
        (side == RecordSide.Dst ? State(group) : Control(group, 0)).Append(":enrollment");

    /// <summary>The fence an instance move guards a data key with, on the given side.</summary>
    internal RedisKey InstanceFence(RecordSide side, string dataKey)
    {
        if (side == RecordSide.Src)
        {
            return ReverseFence(dataKey);
        }

        return RedisHashTag.HasValidTag(dataKey) ? ForwardFence(dataKey) : InSlotOf(dataKey, "g:" + ShortHash(dataKey));
    }

    /// <summary>The glob of every instance marker record, as a logical pattern.</summary>
    internal string InstanceMarkerPattern() =>
        $"{KeyComposer.EscapeGlob(LibraryPrefix + Keyspace)}:{(Cluster ? "{*}:" : string.Empty)}{KeyRecordStart}*{MarkerSuffix}";

    /// <summary>The data key whose marker record is <paramref name="markerKey"/>; null when the name is no such record.</summary>
    internal string? InstanceMarkedKey(string markerKey)
    {
        var head = LibraryPrefix + Keyspace + ":";
        if (!markerKey.StartsWith(head, StringComparison.Ordinal) || !markerKey.EndsWith(MarkerSuffix, StringComparison.Ordinal))
        {
            return null;
        }

        var start = head.Length;
        if (Cluster)
        {
            // The slot tag holds no brace, so the first close ends it.
            var close = markerKey.IndexOf("}:", start, StringComparison.Ordinal);
            start = close < 0 ? markerKey.Length : close + 2;
        }

        var end = markerKey.Length - MarkerSuffix.Length;
        if (end - start <= KeyRecordStart.Length || string.CompareOrdinal(markerKey, start, KeyRecordStart, 0, KeyRecordStart.Length) != 0)
        {
            return null;
        }

        var dataKey = markerKey[(start + KeyRecordStart.Length)..end];
        return InSlotOf(dataKey, KeyRecordStart + dataKey).Append(MarkerSuffix) == markerKey ? dataKey : null;
    }

    internal InstanceKeyRecords WitnessRecords(RecordSide side, string group, string dataKey)
    {
        var records = InstanceRecords(side, group, dataKey);
        return new InstanceKeyRecords(
            records.Effect with { Tokens = InSlotOf(dataKey, "witness-key:tokens:" + dataKey) },
            InSlotOf(dataKey, "witness-key:peer:" + dataKey),
            InSlotOf(dataKey, "witness-key:tokens-digest:" + dataKey),
            InSlotOf(dataKey, "witness-key:peer-digest:" + dataKey),
            InSlotOf(dataKey, "witness-key:proven:" + dataKey));
    }

    internal RedisKey WitnessKeyReceipt(string dataKey, bool peer) =>
        InSlotOf(dataKey, (peer ? "witness-key:peer-repair:" : "witness-key:token-repair:") + dataKey);

    internal RedisKey WitnessIndex(string group, int slot) => WitnessShardKey(group, slot, "index");

    internal RedisKey WitnessShardKey(string group, int slot, string kind)
    {
        ValidateName(group, nameof(group));
        var tag = Cluster ? $"{{{SlotTags.For(_prefixSlot ?? slot)}}}:" : string.Empty;
        return $"{LibraryPrefix}{Keyspace}:{tag}witness:{kind}:{group}";
    }

    // True for a prefix that tags every key; false for one with no braces; throws for one whose braces would take part of the key into the tag.
    private static bool PrefixTag(string prefix)
    {
        var open = prefix.IndexOf('{');
        if (open < 0)
        {
            return false;
        }

        var close = prefix.IndexOf('}', open + 1);
        if (close > open + 1)
        {
            return true;
        }

        throw new ArgumentException($"The connection prefix '{prefix}' has an empty or unmatched brace, so the slot of a key would depend on the key's own text.", nameof(prefix));
    }

    private static string ShortHash(string key)
    {
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(key), digest);
        return Convert.ToBase64String(digest[..8]).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private string GroupCacheKey(string group, string cacheId, string infix)
    {
        ValidateName(group, nameof(group));
        ValidateName(cacheId, nameof(cacheId));
        return $"{LibraryPrefix}{Keyspace}:{{{group}}}:{infix}:{cacheId}";
    }

    private string UnitPrefix(string group, string unit)
    {
        ValidateName(group, nameof(group));
        ValidateName(unit, nameof(unit));
        return $"{LibraryPrefix}{Keyspace}:{{{group}:{unit}}}";
    }

    private RedisKey InSlotOf(string dataKey, string rest)
    {
        if (!Cluster)
        {
            return $"{LibraryPrefix}{Keyspace}:{rest}";
        }

        return $"{LibraryPrefix}{Keyspace}:{{{SlotTags.For(SlotOf(dataKey))}}}:{rest}";
    }

    private string SameSlot(string dataKey, string name)
    {
        if (Cluster && SlotOf(name) != SlotOf(dataKey))
        {
            throw new ArgumentException($"The key '{dataKey}' carries no hash tag, so a name built on it would leave its slot.", nameof(dataKey));
        }

        return name;
    }
}
