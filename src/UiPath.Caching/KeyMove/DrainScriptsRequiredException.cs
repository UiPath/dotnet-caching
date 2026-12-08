using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The drain switch of set caches and streams needs scripts, and this server refuses them; there is no transaction fallback.</summary>
internal sealed class DrainScriptsRequiredException : RedisException
{
    internal const string Reason = "drain_requires_scripts";

    public DrainScriptsRequiredException()
        : base(Reason)
    {
    }

    public DrainScriptsRequiredException(Exception inner)
        : base(Reason, inner)
    {
    }
}
