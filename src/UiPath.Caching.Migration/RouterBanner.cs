using System.Globalization;
using Microsoft.Extensions.Logging;

namespace UiPath.Caching.Migration;

/// <summary>The one startup line that says which settings are in force and which one wins.</summary>
internal static partial class RouterBanner
{
    public static string Describe(RouterBuilder builder, string processId) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"Caching router settings: caches={builder.Registrations.Count}; excluded={Excluded(builder)}; identity process id={processId} ({(builder.NodeIdentity is null ? "generated" : "UseNodeIdentity")}); " +
            $"group predicate=UseLibraryWhen, polled every {builder.LibraryPollInterval}; bypass={(builder.BypassFlag is null ? "none (EnterBypassAsync only)" : $"UseBypassWhen, polled every {builder.BypassPollInterval}")}; cutover={(builder.CutoverPredicate is null ? "none" : $"UseCutoverWhen, polled every {builder.CutoverPollInterval}")}; write format={(builder.WriteFormatPredicate is null ? "stack default" : $"UseWriteFormatWhen, polled every {builder.WriteFormatPollInterval}")}; " +
            $"source timeout={builder.SourceTimeout ?? TimeSpan.FromSeconds(30)} ({(builder.SourceTimeout is null ? "default" : "UseSourceTimeout")}); " +
            $"settle bound={(builder.SettleBound is { } bound ? $"{bound} (UseLibrarySettleBound)" : "from the connection")}; " +
            $"precedence, first wins: {string.Join(" > ", RoutePrecedence.Order)}.");

    public static void Log(ILogger logger, RouterBuilder builder, string processId) => LogBanner(logger, Describe(builder, processId));

    private static string Excluded(RouterBuilder builder) =>
        builder.Excluded.Count == 0 ? "none" : string.Join(", ", builder.Excluded.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"{e.Key} ({e.Value})"));

    [LoggerMessage(Level = LogLevel.Information, Message = "{Banner}")]
    private static partial void LogBanner(ILogger logger, string banner);
}
