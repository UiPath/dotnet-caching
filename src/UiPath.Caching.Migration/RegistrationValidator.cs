using System.Buffers;
using System.Globalization;
using System.Reflection;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The library settings of the router's stack that would change what the application's own client sees, checked when the router is built; a test pins the option list so a new option is caught.</summary>
internal static class RegistrationValidator
{
    internal const string ExpectedReplicasPerMasterSetting = "ExpectedReplicasPerMaster";
    internal const string EvictionPolicySetting = "EvictionPolicy";
    internal const string ClockSkewBoundSetting = "ClockSkewBound";
    internal const string FailoverEvidenceSetting = "FailoverEvidence";
    private const string NoEvictionPolicy = "noeviction";
    private const string AllKeysPolicyPrefix = "allkeys-";
    private const string VolatilePolicyPrefix = "volatile-";

    private static readonly SearchValues<char> PolicyWordLetters = SearchValues.Create("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ");

    /// <summary>Every broken rule, one line each; empty when the stack matches the source.</summary>
    public static IReadOnlyList<string> Violations(CacheOptions cacheOptions, RedisCacheOptions redisOptions)
    {
        var violations = new List<string>();
        if (redisOptions.RedisKeyStrategyFactory is not PassThroughKeyStrategyFactory)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.RedisKeyStrategyFactory)} is replaced: the router's keys are the source's key text, verbatim.");
        }

        if (redisOptions.KeyFormat is not null)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.KeyFormat)} is set: the router's keys are the source's key text, verbatim.");
        }

        if (redisOptions.CacheKeyStrategy is not null)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.CacheKeyStrategy)} is set: it would transform the source's key text.");
        }

        if (redisOptions.EntryFactory is not null)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.EntryFactory)} is set: the entry must be the value the source writes.");
        }

        AddWriteFormatViolations(redisOptions, violations);

        if (redisOptions.RemoveUnreadable)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.RemoveUnreadable)} is on: a value only the source can read would be deleted.");
        }

        if (redisOptions.PipelinedHashMerges)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.PipelinedHashMerges)} is on: a merge must clear the tag field of a hash and set its expiry in one transaction.");
        }

        if (redisOptions.ReadFrom != RedisReadFrom.Master)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.ReadFrom)} is {redisOptions.ReadFrom}: reads go to the primary, as the source's do.");
        }

        if (redisOptions.FrameClock != FrameClock.Server)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.FrameClock)} is {redisOptions.FrameClock}: the router's reads judge by the server's clock, as the source's do.");
        }

        // The router's provider is Redis-only, passes absolute deadlines and awaits its writes, so jitter, fail-safe, background writes and the local tier's lifetimes and jitter never reach it.
        // The router's caches never use it, but an inherited policy the library itself would refuse is refused here too.
        if (cacheOptions.DefaultCachePolicy is { FailSafeDistributedReadTimeout.Ticks: > 0 } inherited && inherited.FailSafeTimeout is not { Ticks: > 0 })
        {
            violations.Add($"{nameof(CacheOptions.DefaultCachePolicy)}.{nameof(CachePolicy.FailSafeDistributedReadTimeout)} {CachePolicyFactoryValidator.ReadTimeoutNeedsGeneratorTimeout}");
        }

        if (cacheOptions.DefaultCachePolicy?.Serializer is not null)
        {
            violations.Add($"{nameof(CacheOptions.DefaultCachePolicy)}.{nameof(CachePolicy.Serializer)} is set: values are written in the source's format only (its envelope, or the library's own JSON without one).");
        }

        return violations;
    }

    public static void ThrowIfInvalid(CacheOptions cacheOptions, RedisCacheOptions redisOptions)
    {
        if (Violations(cacheOptions, redisOptions) is { Count: > 0 } violations)
        {
            throw new InvalidOperationException(
                "The router's library stack has settings that would change what the application's own client sees. Remove them from the router's configuration section: "
                + string.Join(" ", violations));
        }
    }

    /// <summary>Every broken rule of the server facts set under the router's <c>KeyMove</c> section, one line each; empty when both are unset or valid.</summary>
    public static IReadOnlyList<string> KeyMoveViolations(IConfigurationSection keyMove)
    {
        var violations = new List<string>();
        if (!TryReadReplicas(keyMove, out _))
        {
            violations.Add($"{keyMove.Path}:{ExpectedReplicasPerMasterSetting} must be a whole number, 0 or more: the replicas each Redis primary is configured with.");
        }

        if (ReadEvictionPolicy(keyMove) is { } policy && !IsPolicyName(policy))
        {
            violations.Add($"{keyMove.Path}:{EvictionPolicySetting} must name a Redis maxmemory-policy, such as noeviction or volatile-lru.");
        }

        if (!TryReadClockSkewBound(keyMove, out _))
        {
            violations.Add($"{keyMove.Path}:{ClockSkewBoundSetting} must be a positive duration, or -00:00:00.001 to turn the server clock check off.");
        }

        if (!TryReadFailoverEvidence(keyMove, out _))
        {
            violations.Add($"{keyMove.Path}:{FailoverEvidenceSetting} must be {nameof(FailoverEvidence.Strong)} or {nameof(FailoverEvidence.Simple)}: how a move notices that a Redis server failed over.");
        }

        return violations;
    }

    public static void ThrowIfInvalidKeyMove(IConfigurationSection keyMove)
    {
        if (KeyMoveViolations(keyMove) is { Count: > 0 } violations)
        {
            throw new InvalidOperationException(string.Join(" ", violations));
        }
    }

    /// <summary>The value of every scalar option of the stack, for the startup log.</summary>
    public static string Describe(CacheOptions cacheOptions, RedisCacheOptions redisOptions) =>
        string.Join("; ", Values("Redis", redisOptions).Concat(Values("Redis.FormatNegotiation", redisOptions.FormatNegotiation)).Concat(Values("Caching", cacheOptions)));

    internal static IEnumerable<string> Values(string prefix, object options) =>
        options.GetType()
            .GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Where(property => property.CanRead && property.GetIndexParameters().Length == 0)
            .OrderBy(property => property.Name, StringComparer.Ordinal)
            .Select(property => $"{prefix}.{property.Name}={Render(property.GetValue(options))}");

    /// <summary>The configured bound on a server clock's distance from this node's; false when it is neither positive nor infinite, null when it is unset.</summary>
    internal static bool TryReadClockSkewBound(IConfigurationSection keyMove, out TimeSpan? bound)
    {
        bound = null;
        var text = keyMove[ClockSkewBoundSetting];
        if (string.IsNullOrWhiteSpace(text))
        {
            return true;
        }

        if (!TimeSpan.TryParse(text.Trim(), CultureInfo.InvariantCulture, out var value) || (value <= TimeSpan.Zero && value != Timeout.InfiniteTimeSpan))
        {
            return false;
        }

        bound = value;
        return true;
    }

    /// <summary>The configured replica count; false when the value is not a whole number of 0 or more, null when it is unset.</summary>
    internal static bool TryReadReplicas(IConfigurationSection keyMove, out int? replicas)
    {
        replicas = null;
        var text = keyMove[ExpectedReplicasPerMasterSetting];
        if (string.IsNullOrWhiteSpace(text))
        {
            return true;
        }

        if (!int.TryParse(text.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var count))
        {
            return false;
        }

        replicas = count;
        return true;
    }

    /// <summary>The configured failover evidence, null when it is unset; false for an empty value, for child settings and for any other name.</summary>
    internal static bool TryReadFailoverEvidence(IConfigurationSection keyMove, out FailoverEvidence? evidence)
    {
        var setting = keyMove.GetSection(FailoverEvidenceSetting);
        evidence = setting.Value?.Trim().ToUpperInvariant() switch
        {
            "STRONG" => FailoverEvidence.Strong,
            "SIMPLE" => FailoverEvidence.Simple,
            _ => null,
        };
        return (evidence is not null || setting.Value is null) && !setting.GetChildren().Any();
    }

    /// <summary>The replica count of one side of an instance move, null when unset; unlike the shared setting, an empty value is refused.</summary>
    internal static int? ReadSideReplicas(IConfigurationSection side)
    {
        var setting = side.GetSection(ExpectedReplicasPerMasterSetting);
        var empty = setting.Value is { } text && string.IsNullOrWhiteSpace(text);
        if (empty || setting.GetChildren().Any() || !TryReadReplicas(side, out var replicas))
        {
            throw new InvalidOperationException($"{setting.Path} must be a whole number, 0 or more: the replicas each Redis primary of that instance is configured with.");
        }

        return replicas;
    }

    /// <summary>The memory capacity of each primary of one side of an instance move, null when unset; an empty value is refused.</summary>
    internal static long? ReadSideCapacity(IConfigurationSection side)
    {
        var setting = side.GetSection(nameof(StageDriverOptions.MemoryCapacityBytes));
        var nested = setting.GetChildren().Any();
        if (setting.Value is null && !nested)
        {
            return null;
        }

        if (nested || !long.TryParse(setting.Value?.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var capacity) || capacity <= 0)
        {
            throw new InvalidOperationException($"{setting.Path} must be a positive whole number: the memory capacity of each Redis primary of that instance, in bytes.");
        }

        return capacity;
    }

    /// <summary>The attested policy name, trimmed; null when it is unset.</summary>
    internal static string? ReadEvictionPolicy(IConfigurationSection keyMove) =>
        keyMove[EvictionPolicySetting] is { } text && !string.IsNullOrWhiteSpace(text) ? text.Trim() : null;

    private static string Render(object? value) => value switch
    {
        null => "none",
        string text => text,
        Uri uri => uri.ToString(),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        bool flag => flag ? "true" : "false",
        System.Collections.ICollection collection => $"{collection.Count} entries",
        _ => value.GetType().Name,
    };

    // noeviction, or allkeys- or volatile- and a word, so a later Redis policy of either family is accepted.
    private static bool IsPolicyName(string policy)
    {
        if (policy.Equals(NoEvictionPolicy, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        var family = PolicyFamily(policy);
        if (family is null || policy.Length == family.Length)
        {
            return false;
        }

        return !policy.AsSpan(family.Length).ContainsAnyExcept(PolicyWordLetters);
    }

    // The allkeys- or volatile- prefix the policy starts with; null for neither.
    private static string? PolicyFamily(string policy)
    {
        if (policy.StartsWith(AllKeysPolicyPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return AllKeysPolicyPrefix;
        }

        if (policy.StartsWith(VolatilePolicyPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return VolatilePolicyPrefix;
        }

        return null;
    }

    // The settings the router applies per call, to the writes of a group that has cut over, and the replay limit that needs them.
    private static void AddWriteFormatViolations(RedisCacheOptions redisOptions, List<string> violations)
    {
        if (redisOptions.EntryMetadataEnabled)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.EntryMetadataEnabled)} is on: the source must receive values in its own format.");
        }

        if (redisOptions.WriteStamp)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.WriteStamp)} is on: the router stamps only the writes of a group that has cut over, per call.");
        }

        if (redisOptions.RemoveTombstone is not null)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.RemoveTombstone)} is set: the router leaves a tombstone only for the removals of a group that has cut over, per call.");
        }

        if (redisOptions.DisconnectedWriteReplayLimit < 0)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.DisconnectedWriteReplayLimit)} is {redisOptions.DisconnectedWriteReplayLimit}: it must be 0 (off) or more.");
        }

        if (redisOptions.DisconnectedWriteReplayLimit > 0 && redisOptions.LibraryFrames is null)
        {
            violations.Add($"Redis.{nameof(RedisCacheOptions.DisconnectedWriteReplayLimit)} is {redisOptions.DisconnectedWriteReplayLimit}: the router keeps writes only for a group that writes the library's format, which needs UseWriteFormatWhen.");
        }
    }
}
