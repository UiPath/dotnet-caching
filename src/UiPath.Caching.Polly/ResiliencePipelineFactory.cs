using Polly.CircuitBreaker;
using Polly.Fallback;
using Polly.Retry;
using Polly.Telemetry;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Polly;

public partial class ResiliencePipelineFactory(
    ILoggerFactory loggerFactory,
    TelemetryOptions? telemetryOptions,
    IOptionsMonitor<ResiliencePoliciesOptions> optionsAccessor,
    IDisruptionState? disruptionState)
{
    public ResiliencePipelineFactory(
        ILoggerFactory loggerFactory,
        TelemetryOptions? telemetryOptions,
        IOptionsMonitor<ResiliencePoliciesOptions> optionsAccessor)
        : this(loggerFactory, telemetryOptions, optionsAccessor, null)
    {
    }

    protected ResiliencePoliciesOptions ResilienceOptions => optionsAccessor.CurrentValue;

    protected ILoggerFactory LoggerFactory => loggerFactory;

    protected TelemetryOptions? TelemetryOptions => telemetryOptions;

    public virtual ResiliencePipeline<TResult> Create<TResult>(string? scope, TResult defaultValue) =>
        GetBuilder(LoggerFactory.CreateLogger<ResiliencePipeline<TResult>>(), optionsAccessor.Get(scope ?? Options.DefaultName), defaultValue).Build();

    protected virtual ResiliencePipelineBuilder<TResult> GetBuilder<TResult>(ILogger logger, ResiliencePoliciesOptions resilienceOptions, TResult defaultValue)
    {
        var builder = new ResiliencePipelineBuilder<TResult>();
        if (!resilienceOptions.Enabled)
        {
            return builder;
        }

        // The fallback answers only a broken circuit.
        var breaker = resilienceOptions.DurationOfBreak > TimeSpan.Zero && resilienceOptions.ExceptionsAllowedBeforeBreaking > 1;
        if (breaker && !resilienceOptions.RethrowCircuitBreakerExceptions)
        {
            builder.AddFallback(new FallbackStrategyOptions<TResult>
            {
                
                ShouldHandle = new PredicateBuilder<TResult>().Handle<BrokenCircuitException>(),
                FallbackAction = args =>
                {
                    return Outcome.FromResultAsValueTask(defaultValue);
                },
                OnFallback = args =>
                {
                    LogFallback(logger, args.Context.OperationKey);
                    return default;
                },
            });
        }

        if (breaker)
        {
            builder.AddCircuitBreaker(new CircuitBreakerStrategyOptions<TResult>
            {
                ShouldHandle = args => ValueTask.FromResult(IsFailure(args.Outcome.Exception, args.Context)),
                BreakDuration = resilienceOptions.DurationOfBreak,
                MinimumThroughput = resilienceOptions.ExceptionsAllowedBeforeBreaking,
                OnHalfOpened = args =>
                {
                    LogCircuitHalfOpened(logger, args.Context.OperationKey);
                    return default;
                },
                OnClosed = args =>
                {
                    LogCircuitClosed(logger, args.Context.OperationKey);
                    return default;
                },
                OnOpened = args =>
                {
                    LogCircuitOpened(logger, args.Context.OperationKey, resilienceOptions.DurationOfBreak);
                    return default;
                },
            });
        }

        if (resilienceOptions.RetryCount.GetValueOrDefault() > 0)
        {
            builder.AddRetry(new RetryStrategyOptions<TResult>
            {
                // Not a timeout: the abandoned read is still in flight.
                ShouldHandle = args => ValueTask.FromResult(args.Outcome.Exception is not TimeoutRejectedException && IsFailure(args.Outcome.Exception, args.Context)),
                MaxRetryAttempts = resilienceOptions.RetryCount!.Value,
                BackoffType = DelayBackoffType.Constant,
                DelayGenerator = args => ValueTask.FromResult<TimeSpan?>(TimeSpan.FromMilliseconds(args.AttemptNumber * 100)),
                OnRetry = args =>
                {
                    LogRetry(logger, args.AttemptNumber, args.Context.OperationKey);
                    return default;
                },
            });
        }

        if (resilienceOptions.RequestTimeout.GetValueOrDefault() > TimeSpan.Zero)
        {
            var requestTimeout = resilienceOptions.RequestTimeout.GetValueOrDefault();
            builder.AddTimeout(new TimeoutStrategyOptions
            {
                Timeout = requestTimeout,

                // Per execution: a window can open after the pipeline is built.
                TimeoutGenerator = disruptionState is null
                    ? null
                    : _ => ValueTask.FromResult(ResolveTimeout(disruptionState, resilienceOptions, requestTimeout)),
                OnTimeout = args =>
                {
                    LogTimedOut(logger, args.Timeout.TotalMilliseconds, args.Context.OperationKey);
                    return default;
                },
            });
        }


        if (resilienceOptions.TelemetryEnabled && TelemetryOptions != null)
        {
            builder.ConfigureTelemetry(TelemetryOptions);
        }

        return builder;
    }

    private static bool IsFailure(Exception? exception, ResilienceContext context) =>
        exception is not null && !(exception is OperationCanceledException && context.CancellationToken.IsCancellationRequested);

    private static TimeSpan ResolveTimeout(IDisruptionState disruptionState, ResiliencePoliciesOptions resilienceOptions, TimeSpan requestTimeout)
    {
        // Announced windows only: the Azure probe run outlasts the maintenance.
        if (disruptionState.SuggestedTimeout is not { } suggested)
        {
            return requestTimeout;
        }

        var widened = resilienceOptions.DisruptionRequestTimeout ?? suggested;
        return widened > requestTimeout ? widened : requestTimeout;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "OnFallback. Operation key {OperationKey}")]
    private static partial void LogFallback(ILogger logger, string? operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnHalfOpened. Operation key {OperationKey}")]
    private static partial void LogCircuitHalfOpened(ILogger logger, string? operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnClosed. Operation key {OperationKey}")]
    private static partial void LogCircuitClosed(ILogger logger, string? operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "CircuitBreaker OnOpened. Operation key {OperationKey}. Breaking the circuit for {DurationOfBreak}!")]
    private static partial void LogCircuitOpened(ILogger logger, string? operationKey, TimeSpan durationOfBreak);

    [LoggerMessage(Level = LogLevel.Warning, Message = "OnRetry, Attempt: {AttemptNumber}. Operation key {OperationKey}")]
    private static partial void LogRetry(ILogger logger, int attemptNumber, string? operationKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Execution timed out after {TotalMilliseconds} ms. Operation key {OperationKey}")]
    private static partial void LogTimedOut(ILogger logger, double totalMilliseconds, string? operationKey);
}
