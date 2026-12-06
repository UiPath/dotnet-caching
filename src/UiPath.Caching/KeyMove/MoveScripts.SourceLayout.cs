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

    private static readonly string GatedFill = FillScript.Replace(FillAbsent, CheckCacheGate + "\n" + FillAbsent, StringComparison.Ordinal);

    private static readonly string CheckedStringFill = CompareString + FillScript.Replace(FillAbsent, FillCompared, StringComparison.Ordinal);

    public Task<long> CheckedFillAsync(FencedKeys keys, string id, string cacheId, RedisValue value, RedisValue expected, RedisValue fence, long px, string nonce, long fenceTtl, SourceLayout? layout)
    {
        CheckLife(px, nameof(px));
        return LayoutAsync(layout?.CheckedFill ?? CheckedStringFill, [keys.Fence, keys.Data, keys.Control], [value, Ttl(px), nonce, fenceTtl, id, cacheId, expected, fence.IsNull ? RedisValue.EmptyString : fence, fence.IsNull ? "0" : "1"]);
    }

    public Task<long> CheckSourceRowAsync(FencedKeys keys, string id, string cacheId, RedisValue expected, RedisValue fence, string nonce, long fenceTtl, SourceLayout layout, bool delete) =>
        LayoutAsync(layout.CheckRow, [keys.Fence, keys.Data, keys.Control], [delete ? "delete" : "check", 0, nonce, fenceTtl, id, cacheId, expected, fence.IsNull ? RedisValue.EmptyString : fence, fence.IsNull ? "0" : "1"]);

    public Task<long> CreateWithGateAsync(FencedKeys keys, string id, string cacheId, RedisValue value, long px, string nonce, long fenceTtl)
    {
        CheckLife(px, nameof(px));
        return LayoutAsync(GatedFill, [keys.Fence, keys.Data, keys.Control], [value, Ttl(px), nonce, fenceTtl, id, cacheId]);
    }

    private async Task<long> LayoutAsync(string script, RedisKey[] keys, RedisValue[] args, Func<bool>? owned = null)
    {
        RequireOwnership(owned);
        var result = await EvaluateAsync(script, keys, args).ConfigureAwait(false);
        return result is null ? throw new NotSupportedException(SourceLayoutRequiresScripts) : (long)result;
    }

    // Only the data command varies. All control, gate, deadline and fence logic is shared with the string layout.
    internal sealed class SourceLayout(string write, string matches)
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

        public string Set { get; } = ReplaceStorage(write + "\n" + RelativeWrite, SrcSetScript, SourceSet, "write_relative(KEYS[1], ARGV[2], ARGV[3])");
        public string Bump { get; } = ReplaceStorage(write + "\n" + RelativeWrite, BumpScript, BumpSet, "write_relative(KEYS[2], ARGV[3], ARGV[4])");
        public string BumpIf { get; } = ReplaceStorage(write + "\n" + RelativeWrite, BumpIfScript, BumpSet, "write_relative(KEYS[2], ARGV[3], ARGV[4])");
        public string Fill { get; } = ReplaceStorage(write + "\n" + RelativeWrite, FillScript, FillSet, "write_relative(KEYS[2], ARGV[1], ARGV[2])");

        public string CheckedFill { get; } = ReplaceStorage(
            matches + "\n" + write + "\n" + RelativeWrite,
            FillScript.Replace(FillAbsent, FillCompared, StringComparison.Ordinal),
            FillSet,
            "write_relative(KEYS[2], ARGV[1], ARGV[2])");

        public string CheckRow { get; } = matches + "\n" + "if redis.call('HGET', KEYS[3], 'id') ~= ARGV[5] then return -1 end\n" + FillCompared + "\n" + """
            if ARGV[1] == 'delete' then
                redis.call('DEL', KEYS[2])
                redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[4])
            end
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
