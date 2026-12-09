namespace UiPath.Caching.Redis;

internal static partial class FrameScripts
{
    /// <summary>
    /// The read of the key commands, in one step and without a write. KEYS[1] is the key. It answers the class of the value
    /// (0 no key, 1 any value that is no frame with a window, 2 a frame with a window by the whole grammar, 3 a tombstone), the first 15 bytes of a frame of class 2
    /// (its frame expiration and window) and the PTTL. A key of another type is class 1; any other error of the read raises.
    /// </summary>
    internal const string KeyRead = """
        local t = redis.call('PTTL', KEYS[1])
        if t == -2 then return {0, '', t} end
        local ok, h = pcall(redis.call, 'GETRANGE', KEYS[1], 0, 14)
        if not ok then
          local e = h
          if type(e) == 'table' then e = e.err end
          if string.find(tostring(e), 'WRONGTYPE', 1, true) then return {1, '', t} end
          error(h)
        end
        local a, b, f = string.byte(h, 1, 3)
        if a == 15 and b and b >= 48 and b <= 57 then return {3, '', t} end
        local stamped = f and f >= 32 and f < 64
        if stamped then f = f - 32 end
        if a ~= 14 or b ~= 1 or not f or f > 7 or bit.band(f, 1) == 0 or #h < 15 then return {1, '', t} end
        local w = string.byte(h, 12) + 256 * string.byte(h, 13) + 65536 * string.byte(h, 14) + 16777216 * string.byte(h, 15)
        if w == 0 then return {1, '', t} end
        local n = redis.call('STRLEN', KEYS[1])
        local o = 15
        if bit.band(f, 2) ~= 0 then
          if n - o < 8 then return {1, '', t} end
          o = o + 8
        end
        if bit.band(f, 4) ~= 0 then
          if n - o < 2 then return {1, '', t} end
          local l1, l2 = string.byte(redis.call('GETRANGE', KEYS[1], o, o + 1), 1, 2)
          local l = l1 + 256 * l2
          o = o + 2
          if l == 0 or l > 1024 or l > n - o then return {1, '', t} end
          o = o + l
        end
        if stamped then
          if n - o < 8 then return {1, '', t} end
          o = o + 8
        end
        if n > o then
          local c = string.byte(redis.call('GETRANGE', KEYS[1], o, o))
          if c == 14 or c == 15 then return {1, '', t} end
        end
        return {2, h, t}
        """;
}
