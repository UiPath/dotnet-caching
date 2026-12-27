namespace UiPath.Caching.Policies;

/// <summary>Thrown by the built-in resilience pipeline instead of running a command while the circuit is open, when <see cref="ResilienceOptions.RethrowCircuitBreakerExceptions"/> is set. The inner exception is the last failure the circuit breaker counted.</summary>
public sealed class CircuitOpenException : Exception
{
    private const string DefaultMessage = "The circuit is open, so the command was not sent.";

    public CircuitOpenException()
        : base(DefaultMessage)
    {
    }

    public CircuitOpenException(string? message)
        : base(message)
    {
    }

    public CircuitOpenException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }

    internal CircuitOpenException(Exception? lastFailure)
        : base(DefaultMessage, lastFailure)
    {
    }
}
