namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The scripts of the mark: one hash per server with an id that stands for "no write was lost since this id was made".</summary>
internal static class MarkScripts
{
    public const string RaisedAtField = "t";

    // KEYS 1 mark. ARGV 1 the run id its caller read, 2 the id to take when the stored one cannot stay, 3 receipt field or empty, 4 receipt value.
    // The id stays only for the same run id and at most 10 seconds after the last raise. A clock that stepped back by more than that is a gap too, and so is a time that is no number.
    public const string Raise = """
        local time = redis.call('TIME')
        local now = time[1] * 1000 + math.floor(time[2] / 1000)
        local mark = redis.call('HMGET', KEYS[1], 'g', 'r', 't')
        local id = mark[1]
        local raised = tonumber(mark[3] or '')
        local kept = id and #id == 33 and string.find(id, '^m%x+$') and mark[2] == ARGV[1] and raised and math.abs(now - raised) <= 10000
        if not kept then
          id = ARGV[2]
          redis.call('DEL', KEYS[1])
          redis.call('HSET', KEYS[1], 'g', id, 'r', ARGV[1])
        end
        local at = string.format('%.0f', now)
        redis.call('HSET', KEYS[1], 't', at)
        if ARGV[3] ~= '' then redis.call('HSET', KEYS[1], ARGV[3], ARGV[4]) end
        return {id, at, kept and 0 or 1}
        """;

    /// <summary>A Lua function for the scripts that need a proof: true once per receipt, and only while the mark has the id. The script calls it before its first write and refuses on false.</summary>
    public const string Check = """
        local function receipted(mark, id, field, token)
          local held = redis.call('HMGET', mark, 'g', field)
          if held[1] ~= id or held[2] ~= token then return false end
          redis.call('HDEL', mark, field)
          return true
        end
        """;
}
