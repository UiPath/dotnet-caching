namespace UiPath.Caching.Policies;

/// <summary>Settings of the built-in resilience pipeline around the Redis commands, bound from the <c>ResiliencePolicies</c> section of the caching configuration. A value set in code with <c>services.Configure&lt;ResilienceOptions&gt;</c> wins over the section. They do not apply when the application registers its own <see cref="IResiliencePipelineProvider"/> or adds the Polly package's strategies.</summary>
public sealed class ResilienceOptions
{
    /// <summary>False runs each command with no timeout, retry or circuit breaker.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>How long an open circuit stays open, from 500 ms to 1 day; zero or less turns the circuit breaker off.</summary>
    public TimeSpan DurationOfBreak { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The fewest calls in the 30 s window before the circuit can open, which it does once a tenth of them failed; 1 or less turns the circuit breaker off.</summary>
    public int ExceptionsAllowedBeforeBreaking { get; set; } = 200;

    /// <summary>Limit of each attempt of a read, from 10 ms to 1 day; null, zero or less sets none. A write is not cut short.</summary>
    public TimeSpan? RequestTimeout { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Attempts after the first; null, zero or less makes one attempt. A write is repeated only when the failed attempt never ran, or after a lost connection when running it twice leaves the same value.</summary>
    public int? RetryCount { get; set; } = 1;

    /// <summary>Reports each retry, timeout, circuit change and fallback as an event of <see cref="Telemetry.ICachingTelemetryProvider"/>; a call that succeeds reports nothing.</summary>
    public bool TelemetryEnabled { get; set; } = true;

    /// <summary>Throws <see cref="CircuitOpenException"/> while the circuit is open instead of answering with the default value, for code that runs the pipeline itself: a cache catches it like any failed Redis call and answers as for a miss.</summary>
    public bool RethrowCircuitBreakerExceptions { get; set; }

    /// <summary>Replaces <see cref="RequestTimeout"/> during an announced maintenance window, when it is longer; null uses the tier's suggestion.</summary>
    public TimeSpan? DisruptionRequestTimeout { get; set; }

    internal void CopyTo(ResilienceOptions other)
    {
        other.Enabled = Enabled;
        other.DurationOfBreak = DurationOfBreak;
        other.ExceptionsAllowedBeforeBreaking = ExceptionsAllowedBeforeBreaking;
        other.RequestTimeout = RequestTimeout;
        other.RetryCount = RetryCount;
        other.TelemetryEnabled = TelemetryEnabled;
        other.RethrowCircuitBreakerExceptions = RethrowCircuitBreakerExceptions;
        other.DisruptionRequestTimeout = DisruptionRequestTimeout;
    }
}
