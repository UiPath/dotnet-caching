namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The scripts of the mark: one hash per server with an id that stands for "no write was lost since this id was made".</summary>
internal static class MarkScripts
{
    public const string IdField = "g";

    public const string RaisedAtField = "t";

    // KEYS 1 mark. ARGV 1 the run id its caller read, 2 the id to take when the stored one cannot stay, 3 receipt field or empty, 4 receipt value, 5 the time a ticker saw, or empty for a read of a generation, 6 the id a proof saw at its write, or empty.
    // The id stays only for the same run id and at most 10 seconds after the last raise. A raise of a ticker writes nothing when the mark is gone or has another time, and leaves its expiry alone.
    // A raise for a proof writes nothing when the mark has another id: a new primary made that one, and replacing it would count one failover as two.
    public const string Raise = Fresh + """

        local mark = redis.call('HMGET', KEYS[1], 'g', 'r', 't')
        local ticker = ARGV[5] ~= ''
        if ticker and mark[3] ~= ARGV[5] then return {'', mark[3] or '', 0} end
        if ARGV[6] ~= '' and mark[1] ~= ARGV[6] then return {mark[1] or '', mark[3] or '', 0} end
        local fresh, now = markfresh(mark[3])
        local id = mark[1]
        local kept = fresh and id and #id == 33 and string.find(id, '^m[0-9a-f]+$') and mark[2] == ARGV[1]
        if not kept then
          local life = redis.call('PTTL', KEYS[1])
          id = ARGV[2]
          redis.call('DEL', KEYS[1])
          redis.call('HSET', KEYS[1], 'g', id, 'r', ARGV[1])
          if ticker and life >= 0 then redis.call('PEXPIRE', KEYS[1], string.format('%.0f', math.max(life, 1))) end
        elseif not ticker then
          redis.call('PERSIST', KEYS[1])
        end
        local at = string.format('%.0f', now)
        redis.call('HSET', KEYS[1], 't', at)
        if ARGV[3] ~= '' then redis.call('HSET', KEYS[1], ARGV[3], ARGV[4]) end
        return {id, at, kept and 0 or 1}
        """;

    /// <summary>A Lua function for the scripts that need a proof: true once per receipt, and only while the mark has the id and was raised in the last 10 seconds. The script calls it before its first write and refuses on false.</summary>
    public const string Check = Fresh + """

        local function receipted(mark, id, field, token)
          local held = redis.call('HMGET', mark, 'g', field, 't')
          if held[1] ~= id or held[2] ~= token then return false end
          redis.call('HDEL', mark, field)
          return (markfresh(held[3]))
        end
        """;

    // A clock that stepped back by more than the limit is a gap too, and so is a time that is no number.
    private const string Fresh = """
        local function markfresh(raised)
          local time = redis.call('TIME')
          local now = time[1] * 1000 + math.floor(time[2] / 1000)
          raised = tonumber(raised or '')
          return raised ~= nil and math.abs(now - raised) <= 10000, now
        end
        """;
}
