namespace UiPath.Caching.Tests.Redis;

/// <summary>Runs a script with the number functions of a server whose C long has 32 bits (Redis on Windows, a 32-bit build), on any server.</summary>
internal static class NarrowLua
{
    // There %d of a larger number gives the smallest one, and tonumber with a base other than 10 stops at the largest.
    private const string Prelude = """
        local wide_tonumber, wide_string = tonumber, string
        local tonumber = function(value, base)
          if base == nil or base == 10 then return wide_tonumber(value) end
          local n = wide_tonumber(value, base)
          if n and n > 4294967295 then return 4294967295 end
          return n
        end
        local string = setmetatable({format = function(pattern, ...)
          local values, i = {...}, 0
          for kind in wide_string.gmatch((wide_string.gsub(pattern, '%%%%', '')), '%%[^%a]*(%a)') do
            i = i + 1
            local n = wide_tonumber(values[i])
            if (kind == 'd' or kind == 'i') and n and (n > 2147483647 or n < -2147483648) then values[i] = -2147483648 end
          end
          return wide_string.format(pattern, unpack(values))
        end}, {__index = wide_string})
        """ + "\n";

    public static string Of(string script) => Prelude + script;
}
