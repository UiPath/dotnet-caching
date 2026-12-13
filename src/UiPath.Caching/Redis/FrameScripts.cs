namespace UiPath.Caching.Redis;

/// <summary>The server-side scripts of a node that reads entry frames. The refresh runs for every key such a node refreshes, because only the server knows what the key holds when the command lands.</summary>
internal static partial class FrameScripts
{
    /// <summary>The <c>SET</c> option that gives the unwrapped value the requested life left, in milliseconds.</summary>
    internal const string UnwrapOption = "PX";

    /// <summary>The mark in <c>ARGV[1]</c> that asks for no expiration.</summary>
    internal const string Never = "-1";

    internal const string RefreshTemplate = """
        local at = ARGV[1]
        local left = ARGV[3]
        local function today()
          if at == '-1' then return redis.call('PERSIST', KEYS[1]) end
          return redis.call('PEXPIRE', KEYS[1], left)
        end
        local function stamp()
          if at == '-1' then return '\255\255\255\255\255\255\255\127' end
          local n = tonumber(at)
          local b = {}
          for i = 1, 8 do
            b[i] = n % 256
            n = math.floor(n / 256)
          end
          return string.char(unpack(b))
        end
        local function says(e, word)
          if type(e) == 'table' then e = e.err end
          return string.find(tostring(e), word, 1, true) ~= nil
        end
        local ok, h = pcall(redis.call, 'GETRANGE', KEYS[1], 0, 1)
        if not ok then
          if says(h, 'WRONGTYPE') then return today() end
          error(h)
        end
        local a, b = string.byte(h, 1, 2)
        if a == 15 and b and b >= 48 and b <= 57 then return 0 end
        if a ~= 14 or b ~= 1 then return today() end
        local n = redis.call('STRLEN', KEYS[1])
        if n < 3 then return today() end
        local v = redis.call('GETRANGE', KEYS[1], 0, 24)
        local f = string.byte(v, 3)
        local stamped = f >= 32 and f < 64
        if stamped then f = f - 32 end
        local deadline = f == 16 or f == 18 or f == 20 or f == 22
        if (f == 0 and not stamped) or f >= 32 or (f > 7 and not deadline) then return today() end
        local windowed = f % 2 == 1
        local o = 4
        if deadline then
          if n < 11 then return today() end
          o = 12
        elseif windowed then
          if n < 15 then return today() end
          if string.byte(v, 12) + string.byte(v, 13) + string.byte(v, 14) + string.byte(v, 15) == 0 then return today() end
          o = 16
        end
        if f % 4 >= 2 then
          if n - o + 1 < 8 then return today() end
          o = o + 8
        end
        if f % 8 >= 4 then
          if n - o + 1 < 2 then return today() end
          local len = string.byte(v, o) + string.byte(v, o + 1) * 256
          o = o + 2
          if len == 0 or len > 1024 or len > n - o + 1 then return today() end
          o = o + len
        end
        if stamped then
          if n - o + 1 < 8 then return today() end
          o = o + 8
        end
        local c
        if o <= #v then
          c = string.byte(v, o)
        elseif o <= n then
          c = string.byte(redis.call('GETRANGE', KEYS[1], o - 1, o - 1))
        end
        if c == 14 or c == 15 then return today() end
        if windowed then return 0 end
        if ARGV[2] == '1' then
          if deadline then redis.pcall('SETRANGE', KEYS[1], 3, stamp()) end
          return today()
        end
        local inner = redis.call('GETRANGE', KEYS[1], o - 1, -1)
        local set
        if at == '-1' then
          set = { pcall(redis.call, 'SET', KEYS[1], inner) }
        else
          set = { pcall(redis.call, 'SET', KEYS[1], inner, '@OPTION@', left) }
        end
        if set[1] then return 1 end
        if says(set[2], 'syntax') then return 0 end
        error(set[2])
        """;

    /// <summary>The refresh script, for a server that knows <see cref="UnwrapOption"/>.</summary>
    internal static readonly string Refresh = BuildRefresh(UnwrapOption);

    /// <summary>The refresh script with <paramref name="setOption"/> as the <c>SET</c> option of the unwrap, so a test can give it a word that no server knows. ARGV[1] is the requested expiration in Unix milliseconds on the writer's clock, which only a frame's deadline stores, or <see cref="Never"/>; ARGV[2] is 1 while the frame gate is open; ARGV[3] is the life left in milliseconds, which the key's TTL gets, so the server's clock never moves it. Every path ends in one command that writes, or in none, and nothing runs after it, except that an open gate first rewrites the deadline of a frame that carries one. That rewrite may fail, for a user without the <c>SETRANGE</c> grant or at <c>maxmemory</c>; the TTL command still runs and the old deadline stays. The instance move's refusal probe after a discarded transaction is a <c>SETRANGE</c> too, so for such a user it finds no refusal and the side is not blamed.</summary>
    internal static string BuildRefresh(string setOption) =>
        RefreshTemplate.Replace("@OPTION@", setOption, StringComparison.Ordinal);
}
