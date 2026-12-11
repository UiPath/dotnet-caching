using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    private const string SourceLayoutRequiresScripts = "The in-place move layout requires Redis scripting.";
    private const string FillAbsent = "if redis.call('EXISTS', KEYS[2]) == 1 then return 2 end";
    private const string CheckCacheGate = """
        local gate = redis.call('HGET', KEYS[3], 'c:' .. ARGV[6])
        if not gate or string.sub(gate, 1, 6) == 'CLOSED' then return -2 end
        """;
    private const string FillCompared = CheckCacheGate + "\n" + """
        local expected_fence = ARGV[9] == '1' and ARGV[8] or false
        if redis.call('EXISTS', KEYS[2]) == 0 or redis.call('GET', KEYS[1]) ~= expected_fence
            or not matches_move(KEYS[2], ARGV[7]) then return 2 end
        """;

    private const string CompareString = """
        local function matches_move(key, expected)
            return redis.call('TYPE', key).ok == 'string' and redis.call('GET', key) == expected
        end

        """;

    private const string ProbeReverseSourceAbsent = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        local gate = redis.call('HGET', KEYS[2], 'c:' .. ARGV[2])
        if not gate or string.sub(gate, 1, 6) == 'CLOSED' then return -2 end
        if redis.call('EXISTS', KEYS[1]) == 1 then return 2 end
        return 1
        """;

    private const string DeleteIfFenced = """
        if redis.call('GET', KEYS[1]) == ARGV[1] and redis.call('GET', KEYS[2]) == ARGV[2] then return redis.call('DEL', KEYS[2]) end
        return 0
        """;

    private static readonly string CheckedStringFill = CompareString + FillScript.Replace(FillAbsent, FillCompared, StringComparison.Ordinal);
    private static readonly string GatedStandardFill = FillScript.Replace(FillAbsent, CheckCacheGate + "\n" + FillAbsent, StringComparison.Ordinal);

    public Task<long> CheckedFillAsync(FencedKeys keys, string id, string cacheId, RedisValue value, RedisValue expected, RedisValue fence, long px, string nonce, long fenceTtl, SourceLayout? layout)
    {
        CheckLife(px, nameof(px));
        return LayoutAsync(layout?.CheckedFill ?? CheckedStringFill, [keys.Fence, keys.Data, keys.Control], [value, Ttl(px), nonce, fenceTtl, id, cacheId, expected, fence.IsNull ? RedisValue.EmptyString : fence, fence.IsNull ? "0" : "1"]);
    }

    public Task<long> CheckReverseSourceAbsentAsync(FencedKeys source, string id, string cacheId) =>
        LayoutAsync(ProbeReverseSourceAbsent, [source.Data, source.Control], [id, cacheId]);

    /// <summary>Deletes the row a create wrote, only while its fence holds that create's nonce and the row holds its value: a peer add or fill replaces the fence, a peer set changes the value.</summary>
    public Task<long> DeleteStandardIfFencedAsync(FencedKeys standard, string nonce, RedisValue value) => LayoutAsync(DeleteIfFenced, [standard.Fence, standard.Data], [nonce, value]);

    public Task<long> CreateStandardIfAbsentAsync(FencedKeys standard, string id, string cacheId, ReverseCreate create)
    {
        CheckLife(create.TtlMs, nameof(create));
        return LayoutAsync(
            GatedStandardFill,
            [standard.Fence, standard.Data, standard.Control],
            [create.Value, Ttl(create.TtlMs), create.Nonce, create.FenceTtlMs, id, cacheId]);
    }

    // Both sides must be in the same slot. A checked create retires L before it can become authoritative again.
    public Task<long> CreateReverseStandardAsync(FencedKeys source, FencedKeys standard, string id, string cacheId, ReverseCreate create, SourceLayout layout)
    {
        CheckLife(create.TtlMs, nameof(create));
        var observed = create.Observation;
        var side = observed.Side switch
        {
            MoveSide.InPlace => "source",
            MoveSide.Standard => "standard",
            _ => "absent",
        };
        return LayoutAsync(layout.CreateReverseStandard,
            [source.Fence, source.Data, source.Control, standard.Fence, standard.Data, standard.Control],
            [id, cacheId, create.Value, Ttl(create.TtlMs), create.Nonce, create.FenceTtlMs,
                side, observed.Token.IsNull ? RedisValue.EmptyString : observed.Token,
                observed.Fence.IsNull ? RedisValue.EmptyString : observed.Fence, observed.Fence.IsNull ? "0" : "1",
            ]);
    }

    private async Task<long> LayoutAsync(string script, RedisKey[] keys, RedisValue[] args, Func<bool>? owned = null)
    {
        RequireOwnership(owned);
        var result = await EvaluateAsync(script, keys, args).ConfigureAwait(false);
        return result is null ? throw new NotSupportedException(SourceLayoutRequiresScripts) : (long)result;
    }

    internal readonly record struct ReverseCreateObservation(MoveSide? Side, RedisValue Token, RedisValue Fence);

    internal readonly record struct ReverseCreate(RedisValue Value, long TtlMs, string Nonce, long FenceTtlMs, ReverseCreateObservation Observation);

    // Only the data command varies. All control, gate, deadline and fence logic is shared with the string layout.
    internal sealed class SourceLayout(string write, string matches, bool writeSetsExpiry = false)
    {
        private const string MissingStorageCommand = "The move script has no matching data command.";
        private const string SourceSet = "if ARGV[3] == '-1' then redis.call('SET', KEYS[1], ARGV[2]) else redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]) end";
        private const string BumpSet = "if ARGV[4] == '-1' then redis.call('SET', KEYS[2], ARGV[3]) else redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[4]) end";
        private const string FillSet = "if ARGV[2] == '-1' then redis.call('SET', KEYS[2], ARGV[1]) else redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2]) end";
        private const string RelativeWrite = """
            local function write_relative(key, payload, px)
                write_move(key, payload, tonumber(px))
                if px == '-1' then redis.call('PERSIST', key) else redis.call('PEXPIRE', key, px) end
            end

            """;

        private const string ExpiringWrite = """
            local function write_relative(key, payload, px)
                write_move(key, payload, tonumber(px))
            end

            """;

        public string Set { get; } = ReplaceStorage(write + "\n" + Relative(writeSetsExpiry), SrcSetScript, SourceSet, "write_relative(KEYS[1], ARGV[2], ARGV[3])");
        public string Bump { get; } = ReplaceStorage(write + "\n" + Relative(writeSetsExpiry), BumpScript, BumpSet, "write_relative(KEYS[2], ARGV[3], ARGV[4])");
        public string BumpIf { get; } = ReplaceStorage(write + "\n" + Relative(writeSetsExpiry), BumpIfScript, BumpSet, "write_relative(KEYS[2], ARGV[3], ARGV[4])");
        public string Fill { get; } = ReplaceStorage(write + "\n" + Relative(writeSetsExpiry), FillScript, FillSet, "write_relative(KEYS[2], ARGV[1], ARGV[2])");

        public string CheckedFill { get; } = ReplaceStorage(
            matches + "\n" + write + "\n" + Relative(writeSetsExpiry),
            FillScript.Replace(FillAbsent, FillCompared, StringComparison.Ordinal),
            FillSet,
            "write_relative(KEYS[2], ARGV[1], ARGV[2])");

        public string CreateReverseStandard { get; } = matches + "\n" + """
            if redis.call('HGET', KEYS[3], 'id') ~= ARGV[1]
                or redis.call('HGET', KEYS[6], 'id') ~= ARGV[1] then return -1 end
            local source_gate = redis.call('HGET', KEYS[3], 'c:' .. ARGV[2])
            local standard_gate = redis.call('HGET', KEYS[6], 'c:' .. ARGV[2])
            if not source_gate or not standard_gate or string.sub(source_gate, 1, 6) == 'CLOSED'
                or string.sub(standard_gate, 1, 6) == 'CLOSED' then return -2 end

            local expected_fence = ARGV[10] == '1' and ARGV[9] or false
            if ARGV[7] == 'source' then
                if redis.call('EXISTS', KEYS[5]) == 1 or redis.call('GET', KEYS[1]) ~= expected_fence
                    or not matches_move(KEYS[2], ARGV[8]) then return 2 end
            elseif ARGV[7] == 'standard' then
                if redis.call('EXISTS', KEYS[2]) == 1 or redis.call('GET', KEYS[4]) ~= expected_fence
                    or redis.call('GET', KEYS[5]) ~= ARGV[8] then return 2 end
            elseif redis.call('EXISTS', KEYS[2], KEYS[5]) > 0 then return 2 end

            if ARGV[4] == '-1' then
                redis.call('SET', KEYS[5], ARGV[3])
            else
                redis.call('SET', KEYS[5], ARGV[3], 'PX', ARGV[4])
            end
            redis.call('DEL', KEYS[2])
            redis.call('SET', KEYS[1], ARGV[5], 'PX', ARGV[6])
            redis.call('SET', KEYS[4], ARGV[5], 'PX', ARGV[6])
            return 1
            """;

        public string Publish { get; } = ReplaceStorage(
            write + "\n",
            PubScript,
            "redis.call('SET', KEYS[2], ARGV[2])",
            "write_move(KEYS[2], ARGV[2], tonumber(ARGV[3]))\nif ARGV[3] == '-1' then redis.call('PERSIST', KEYS[2]) end");

        public string CompareDelete { get; } = ReplaceStorage(matches + "\n", CmpDelScript, "redis.call('GET', KEYS[1]) == ARGV[1]", "matches_move(KEYS[1], ARGV[1])");

        public static string ValidationScript(string write, string matches) => write + "\n" + matches + "\n" +
            "return type(write_move) == 'function' and type(matches_move) == 'function' and 1 or 0";

        // An adapter whose write sets the expiry gets no second expiry command.
        private static string Relative(bool writeSetsExpiry) => writeSetsExpiry ? ExpiringWrite : RelativeWrite;

        private static string ReplaceStorage(string prefix, string script, string native, string adapted)
        {
            if (!script.Contains(native, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(MissingStorageCommand);
            }

            return prefix + script.Replace(native, adapted, StringComparison.Ordinal);
        }
    }
}
