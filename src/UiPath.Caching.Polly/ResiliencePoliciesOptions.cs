namespace UiPath.Caching.Polly;

public class ResiliencePoliciesOptions
{
    public bool Enabled { get; set; } = true;

    public TimeSpan DurationOfBreak { get; set; } = TimeSpan.FromSeconds(10);

    public int ExceptionsAllowedBeforeBreaking { get; set; } = 200;

    public TimeSpan? RequestTimeout { get; set; } = TimeSpan.FromSeconds(1);

    public int? RetryCount { get; set; } = 1;

    public bool TelemetryEnabled { get; set; } = true;

    public bool RethrowCircuitBreakerExceptions { get; set; }

    /// <summary>Replaces <see cref="RequestTimeout"/> during an announced window; unset uses the tier's suggestion.</summary>
    public TimeSpan? DisruptionRequestTimeout { get; set; }
}
