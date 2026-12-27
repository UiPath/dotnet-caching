using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Policies;

/// <summary>Logs and reports what a pipeline did to a call. The messages are the Polly package's, with the pipeline's name as the operation key.</summary>
internal sealed partial class ResilienceEvents(string pipeline, ILogger logger, ICachingTelemetryProvider? telemetry)
{
    private const string EventPrefix = "uipath.caching.resilience.";

    private readonly ILogger _logger = logger;

    /// <summary>Reports <paramref name="calls"/> calls the open circuit answered with the default value.</summary>
    public void Fallback(long calls)
    {
        LogFallback(pipeline, calls);
        telemetry?.TryTrackEvent(EventPrefix + "fallback", [new("pipeline", pipeline)], [new("count", calls)]);
    }

    public void CircuitHalfOpened()
    {
        LogCircuitHalfOpened(pipeline);
        Track(EventPrefix + "circuit_half_opened");
    }

    public void CircuitClosed()
    {
        LogCircuitClosed(pipeline);
        Track(EventPrefix + "circuit_closed");
    }

    public void CircuitOpened(TimeSpan durationOfBreak)
    {
        LogCircuitOpened(pipeline, durationOfBreak);
        Track(EventPrefix + "circuit_opened");
    }

    public void Retried(int attempt)
    {
        LogRetry(attempt, pipeline);
        Track(EventPrefix + "retried");
    }

    public void TimedOut(TimeSpan timeout)
    {
        LogTimedOut(timeout.TotalMilliseconds, pipeline);
        Track(EventPrefix + "timed_out");
    }

    private void Track(string name) => telemetry?.TryTrackEvent(name, [new("pipeline", pipeline)]);

    [LoggerMessage(Level = LogLevel.Warning, Message = "OnFallback. Operation key {OperationKey}. Calls answered with the default value: {Calls}")]
    private partial void LogFallback(string operationKey, long calls);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnHalfOpened. Operation key {OperationKey}")]
    private partial void LogCircuitHalfOpened(string operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnClosed. Operation key {OperationKey}")]
    private partial void LogCircuitClosed(string operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnOpened. Operation key {OperationKey}. Breaking the circuit for {DurationOfBreak}!")]
    private partial void LogCircuitOpened(string operationKey, TimeSpan durationOfBreak);

    [LoggerMessage(Level = LogLevel.Warning, Message = "OnRetry, Attempt: {AttemptNumber}. Operation key {OperationKey}")]
    private partial void LogRetry(int attemptNumber, string operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Execution timed out after {TotalMilliseconds} ms. Operation key {OperationKey}")]
    private partial void LogTimedOut(double totalMilliseconds, string operationKey);
}
