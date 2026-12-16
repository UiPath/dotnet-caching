namespace UiPath.Caching.Migration;

/// <summary>The source client's own timeout, the larger of its sync and async timeouts and at most <see cref="Ceiling"/>, which a router with a source connection and no <see cref="RouterBuilder.UseSourceTimeout"/> takes as its source timeout.</summary>
internal static partial class SourceClientTimeout
{
    /// <summary>Names where a source timeout came from, as the startup line says it.</summary>
    public const string FromBuilder = "UseSourceTimeout";
    public const string FromClient = "source client";
    public const string FromFallback = "30 second fallback";

    /// <summary>The default without a source connection, and the most a client's timeout raises it to, so a client tuned for bulk work does not lengthen a mode change.</summary>
    public static readonly TimeSpan Ceiling = TimeSpan.FromSeconds(30);

    /// <summary>The source timeout to use: the client's, capped at <see cref="Ceiling"/>, or <see cref="Ceiling"/> without a source connection or when its configuration cannot be read (logged).</summary>
    public static TimeSpan Of(Func<IDatabase>? source, ILogger logger) => Resolve(source, logger).Timeout;

    /// <summary>The source timeout and where it came from.</summary>
    public static (TimeSpan Timeout, string Origin) Resolve(Func<IDatabase>? source, ILogger logger)
    {
        if (source is null)
        {
            return (Ceiling, FromFallback);
        }

        try
        {
            var multiplexer = source().Multiplexer;
            var configured = ConfigurationOptions.Parse(multiplexer.Configuration, ignoreUnknown: true);
            configured.SyncTimeout = multiplexer.TimeoutMilliseconds;
            var milliseconds = Math.Max(multiplexer.TimeoutMilliseconds, configured.AsyncTimeout);
            return milliseconds > 0 ? (TimeSpan.FromMilliseconds(Math.Min(milliseconds, Ceiling.TotalMilliseconds)), FromClient) : (Ceiling, FromFallback);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogUnreadable(logger, Ceiling, ex);
            return (Ceiling, FromFallback);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The source connection's timeouts could not be read, so the router's source timeout is {Timeout}. Set UseSourceTimeout to your source client's timeout.")]
    private static partial void LogUnreadable(ILogger logger, TimeSpan timeout, Exception exception);
}
