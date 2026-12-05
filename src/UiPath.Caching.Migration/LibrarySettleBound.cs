using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The longest a library write can stay in flight: the pipeline timeout of a call plus the longest command timeout the connection can apply.</summary>
internal static class LibrarySettleBound
{
    /// <summary>The longest bound the router supports; a pending window is a timer.</summary>
    internal static readonly TimeSpan Horizon = TimeSpan.FromDays(1);

    /// <summary>The pipeline timeout of one library call.</summary>
    internal static readonly TimeSpan Pipeline = TimeSpan.FromSeconds(1);

    /// <summary>The library never relaxes a timeout past this.</summary>
    internal static readonly TimeSpan Ceiling = TimeSpan.FromSeconds(600);

    /// <param name="pipeline">The library pipeline timeout of one call.</param>
    /// <param name="liveConfiguration">The configuration of the multiplexer that sent the command, or null when none was ever seen.</param>
    public static TimeSpan Compute(TimeSpan pipeline, string? liveConfiguration) =>
        pipeline + (CommandTimeout(liveConfiguration) ?? Ceiling);

    /// <summary>The command timeout a configuration text names, or null when it cannot be read.</summary>
    public static TimeSpan? CommandTimeout(string? configuration)
    {
        if (string.IsNullOrWhiteSpace(configuration))
        {
            return null;
        }

        try
        {
            return EffectiveCommandTimeout(ConfigurationOptions.Parse(configuration));
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    /// <summary>Startup check of the configured connection: a timeout past the horizon is refused instead of shortened.</summary>
    public static void ThrowIfBeyondHorizon(RedisConnectionOptions? connection)
    {
        TimeSpan timeout;
        try
        {
            var provider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, Options.Create(connection ?? new RedisConnectionOptions()));
            timeout = EffectiveCommandTimeout(provider.GetConfiguration());
        }
        catch (ArgumentException)
        {
            return;
        }

        if (timeout > Horizon)
        {
            throw new InvalidOperationException($"The connection's effective command timeout of {timeout} is longer than the {Horizon.TotalHours:0} hours the router can keep a write of unknown outcome protected. Lower the typed SyncTimeout or AsyncTimeout, their connection-string equivalents (syncTimeout or asyncTimeout), or the maintenance relaxed timeout.");
        }
    }

    private static TimeSpan EffectiveCommandTimeout(ConfigurationOptions options)
    {
#pragma warning disable SER010 // Server-standard maintenance notifications are for evaluation purposes only
        var relaxed = options.MaintenanceRelaxedTimeout;
#pragma warning restore SER010
        var bound = TimeSpan.FromMilliseconds(Math.Max(options.AsyncTimeout, options.SyncTimeout));
        return relaxed > bound ? relaxed : bound;
    }
}
