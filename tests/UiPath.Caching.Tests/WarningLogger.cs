using Microsoft.Extensions.Logging;

namespace UiPath.Caching.Tests;

/// <summary>Records the warning and information messages a component logs.</summary>
internal sealed class WarningLogger : ILogger
{
    private readonly List<string> _warnings = [];
    private readonly List<string> _informations = [];

    public IReadOnlyList<string> Warnings => _warnings;

    public IReadOnlyList<string> Informations => _informations;

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (logLevel == LogLevel.Warning)
        {
            _warnings.Add(formatter(state, exception));
        }
        else if (logLevel == LogLevel.Information)
        {
            _informations.Add(formatter(state, exception));
        }
    }
}
