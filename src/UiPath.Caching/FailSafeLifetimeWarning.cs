using UiPath.Caching.Config;

namespace UiPath.Caching;

/// <summary>Warns once per policy that enables fail-safe on a cache with no size limit, where nothing caps how many values are kept, and logs once per policy that keeps a stale window in Redis.</summary>
internal static partial class FailSafeLifetimeWarning
{
    internal const string DefaultPolicyName = "(default)";

    /// <summary>Logs one warning for the default policy and each named policy that enables fail-safe, unless <paramref name="sizeLimit"/> caps the kept values.</summary>
    public static void Log(ILogger logger, string provider, ICachePolicyFactory policies, long? sizeLimit)
    {
        // As the kept-value store reads it: zero or less is no limit.
        if (sizeLimit > 0)
        {
            return;
        }

        Check(logger, provider, DefaultPolicyName, policies.Default);
        foreach (var name in policies.Keys)
        {
            Check(logger, provider, name, policies.Resolve(name));
        }
    }

    /// <summary>Logs one line for the default policy and each named policy that keeps a stale window in Redis, naming the window: a warning when the window is not set by <see cref="CachePolicy.FailSafeDistributedMaxStaleAge"/>.</summary>
    public static void LogRedisWindows(ILogger logger, ICachePolicyFactory policies)
    {
        CheckWindow(logger, DefaultPolicyName, policies.Default);
        foreach (var name in policies.Keys)
        {
            CheckWindow(logger, name, policies.Resolve(name));
        }
    }

    /// <summary>The stale window a policy keeps in Redis: the distributed age, then the local one, then the default, in whole seconds from 1 to <see cref="uint.MaxValue"/>; zero without both switches.</summary>
    internal static TimeSpan RedisWindow(CachePolicy policy)
    {
        if (policy.FailSafeEnabled != true || policy.FailSafeDistributedEnabled != true)
        {
            return TimeSpan.Zero;
        }

        var age = policy.FailSafeDistributedMaxStaleAge ?? policy.FailSafeMaxStaleAge ?? StaleValues.DefaultMaxStaleAge;
        return TimeSpan.FromSeconds(Math.Clamp(age.Ticks / TimeSpan.TicksPerSecond, 1L, uint.MaxValue));
    }

    private static void Check(ILogger logger, string provider, string name, CachePolicy? policy)
    {
        if (policy?.FailSafeEnabled == true)
        {
            LogUnlimited(logger, name, provider, policy.FailSafeMaxStaleAge ?? StaleValues.DefaultMaxStaleAge);
        }
    }

    private static void CheckWindow(ILogger logger, string name, CachePolicy? policy)
    {
        if (policy is null || RedisWindow(policy) is not { Ticks: > 0 } window)
        {
            return;
        }

        if (policy.FailSafeDistributedMaxStaleAge is null)
        {
            LogRedisWindow(logger, name, window);
        }
        else
        {
            LogRedisWindowSet(logger, name, window);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Policy {Policy} keeps every value it writes in Redis for {Window} after its logical expiration, so Redis holds each key for its lifetime plus that window. Set a shorter FailSafeDistributedMaxStaleAge to use less Redis memory.")]
    private static partial void LogRedisWindow(ILogger logger, string policy, TimeSpan window);

    [LoggerMessage(Level = LogLevel.Information, Message = "Policy {Policy} keeps every value it writes in Redis for {Window} after its logical expiration, as its FailSafeDistributedMaxStaleAge sets, so Redis holds each key for its lifetime plus that window.")]
    private static partial void LogRedisWindowSet(ILogger logger, string policy, TimeSpan window);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Policy {Policy} enables fail-safe while {Provider} SizeLimit is unset: every key written under it keeps its value in memory until FailSafeMaxStaleAge ({MaxStaleAge}) after its local copy expires, whatever LocalMaxExpiration or LocalExpiration is, and nothing caps how many are kept. Set SizeLimit, which then bounds the local entries and the kept values together, or a shorter FailSafeMaxStaleAge.")]
    private static partial void LogUnlimited(ILogger logger, string policy, string provider, TimeSpan maxStaleAge);
}
