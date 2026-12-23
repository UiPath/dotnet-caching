namespace UiPath.Caching.Migration;

/// <summary>The switch state and acknowledgement records in Redis, one cluster slot per application and group, changed by atomic scripts.</summary>
internal sealed class RedisCutoverStore(RouterAdvertisementStore nodes, string keyPrefix, string? scope) : ICutoverStore
{
    private const string Switched = "1";
    private const string StateSuffix = ":sw";
    private const string AckSuffix = ":ack";
    private const long AckExpiryMilliseconds = 24L * 60 * 60 * 1000;

    private const string PublishScript = """
        local current = redis.call('HGET', KEYS[1], ARGV[1])
        local write = true
        if current then
            local incarnation, generation = string.match(current, '^(.*):(%d+)$')
            if incarnation == ARGV[2] and tonumber(generation) > tonumber(ARGV[3]) then
                write = false
            end
        end
        if write then
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. ':' .. ARGV[3])
            redis.call('PEXPIRE', KEYS[1], ARGV[4])
        end
        return { write and 1 or 0, redis.call('GET', KEYS[2]) }
        """;

    private const string CommitScript = """
        if #ARGV == 0 then
            return 0
        end
        for i = 1, #ARGV, 2 do
            if redis.call('HGET', KEYS[1], ARGV[i]) ~= ARGV[i + 1] then
                return 0
            end
        end
        redis.call('SET', KEYS[2], '1')
        return 1
        """;

    public RedisKey StateKey(string group) => keyPrefix + RecordName(scope, group, StateSuffix);

    public RedisKey AckKey(string group) => keyPrefix + RecordName(scope, group, AckSuffix);

    public async Task<SwitchRead> ReadStateAsync(string group, CancellationToken cancellationToken)
    {
        var db = await nodes.DatabaseAsync(cancellationToken).ConfigureAwait(false);
        var value = await db.StringGetAsync(StateKey(group), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        return Parse(value);
    }

    public async Task RestoreSwitchAsync(string group, CancellationToken cancellationToken)
    {
        var db = await nodes.DatabaseAsync(cancellationToken).ConfigureAwait(false);
        await db.StringSetAsync(StateKey(group), Switched, flags: CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task<IReadOnlyList<NodeEntry>> ReadNodesAsync(CancellationToken cancellationToken) => nodes.ReadAllAsync(cancellationToken);

    public async Task<AckPublish> PublishAckAsync(string group, string field, string incarnation, long generation, CancellationToken cancellationToken)
    {
        var db = await nodes.DatabaseAsync(cancellationToken).ConfigureAwait(false);
        RedisValue[] arguments = [field, incarnation, generation, AckExpiryMilliseconds];
        var result = (RedisResult[]?)await db.ScriptEvaluateAsync(PublishScript, [AckKey(group), StateKey(group)], arguments, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (result is not { Length: 2 })
        {
            throw new InvalidOperationException("The acknowledgement script answered something this version does not know.");
        }

        return new AckPublish((long)result[0] == 1, Parse((RedisValue)result[1]));
    }

    public async Task<IReadOnlyDictionary<string, string>> ReadAcksAsync(string group, CancellationToken cancellationToken)
    {
        var db = await nodes.DatabaseAsync(cancellationToken).ConfigureAwait(false);
        var entries = await db.HashGetAllAsync(AckKey(group), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        var records = new Dictionary<string, string>(entries.Length, StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            records[entry.Name!] = entry.Value!;
        }

        return records;
    }

    public async Task<bool> CommitSwitchAsync(string group, IReadOnlyList<KeyValuePair<string, string>> acknowledgements, CancellationToken cancellationToken)
    {
        var db = await nodes.DatabaseAsync(cancellationToken).ConfigureAwait(false);
        var arguments = new RedisValue[acknowledgements.Count * 2];
        for (var i = 0; i < acknowledgements.Count; i++)
        {
            arguments[i * 2] = acknowledgements[i].Key;
            arguments[(i * 2) + 1] = acknowledgements[i].Value;
        }

        var result = await db.ScriptEvaluateAsync(CommitScript, [AckKey(group), StateKey(group)], arguments, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        return (long)result == 1;
    }

    /// <summary>The names of the group's switch state and acknowledgements without the router's key prefix, as its connection sees them.</summary>
    internal static IEnumerable<string> RecordNames(string? scope, string group) => [RecordName(scope, group, StateSuffix), RecordName(scope, group, AckSuffix)];

    /// <summary>The group's record names with the Redis type each one has: the switch record is a string, the acknowledgements are a hash.</summary>
    internal static IEnumerable<KeyValuePair<string, RedisType>> RecordTypes(string? scope, string group) =>
        [new(RecordName(scope, group, StateSuffix), RedisType.String), new(RecordName(scope, group, AckSuffix), RedisType.Hash)];

    /// <summary>Whether the name is exactly the acknowledgements' name of some group of this scope, registered or not.</summary>
    internal static bool IsAckRecordName(string? scope, string name)
    {
        var prefix = $"mg:{{{Encode(scope ?? "_")}:";
        var suffix = "}" + AckSuffix;
        if (name.Length <= prefix.Length + suffix.Length || !name.StartsWith(prefix, StringComparison.Ordinal) || !name.EndsWith(suffix, StringComparison.Ordinal))
        {
            return false;
        }

        var group = name[prefix.Length..^suffix.Length];
        var decoded = Decode(group);
        return RouterGroupNames.IsValid(decoded) && Encode(decoded) == group;
    }

    private static SwitchRead Parse(RedisValue value)
    {
        if (value.IsNull)
        {
            return SwitchRead.Unswitched;
        }

        return (string?)value == Switched ? SwitchRead.Switched : SwitchRead.Unreadable;
    }

    private static string RecordName(string? scope, string group, string suffix) => $"mg:{{{Encode(scope ?? "_")}:{Encode(group)}}}{suffix}";

    private static string Encode(string text) =>
        text.Replace("%", "%25", StringComparison.Ordinal)
            .Replace("{", "%7B", StringComparison.Ordinal)
            .Replace("}", "%7D", StringComparison.Ordinal);

    private static string Decode(string text) =>
        text.Replace("%7B", "{", StringComparison.Ordinal)
            .Replace("%7D", "}", StringComparison.Ordinal)
            .Replace("%25", "%", StringComparison.Ordinal);
}
