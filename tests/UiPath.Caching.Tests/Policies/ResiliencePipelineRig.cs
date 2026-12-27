using Microsoft.Extensions.Logging;
using Polly.CircuitBreaker;
using Polly.Timeout;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Policies;

public enum PipelineKind
{
    BuiltIn,
    Polly,
}

/// <summary>One resilience pipeline on a manual clock, built from the same settings for either implementation, with outcomes named so the two compare equal.</summary>
internal sealed class ResiliencePipelineRig
{
    public const string TimedOut = "timed out";
    public const string Open = "circuit open";
    public const string Canceled = "canceled by the caller";

    private readonly RecordedLogger _logger = new();

    public ResiliencePipelineRig(PipelineKind kind, Action<ResilienceOptions>? configure = null, string name = ResiliencePipelineNames.Read, TimeSpan? suggestedTimeout = null)
    {
        Name = name;
        var options = new ResilienceOptions();
        configure?.Invoke(options);
        SuggestedTimeout = suggestedTimeout;
        var disruption = Substitute.For<IDisruptionState>();
        disruption.SuggestedTimeout.Returns(_ => SuggestedTimeout);
        var loggers = Substitute.For<ILoggerFactory>();
        loggers.CreateLogger(Arg.Any<string>()).Returns(_logger);
        Pipeline = kind == PipelineKind.Polly
            ? Polly(options, loggers, disruption, name)
            : new DefaultResiliencePipelineProvider(options, Clock, loggers, Telemetry, disruption).Get(name);
    }

    public ManualTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    public RecordingTelemetryProvider Telemetry { get; } = new();

    public IResiliencePipeline Pipeline { get; }

    public string Name { get; }

    public TimeSpan? SuggestedTimeout { get; set; }

    /// <summary>The warnings up to their first full stop: Polly's calls carry no operation key, the built-in pipeline logs its name there.</summary>
    public IReadOnlyList<string> Logs => [.. _logger.Records.Select(r => $"{r.Level}: {r.Message.Split(". Operation")[0]}")];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Names the end of a call without moving the clock.</summary>
    public static async Task<string> NameAsync(Task<int> call, CancellationToken? token = null)
    {
        try
        {
            return $"value {await call.WaitAsync(TimeSpan.FromSeconds(30), RealClock.Instance)}";
        }
        catch (OperationCanceledException ex) when (token is { IsCancellationRequested: true } caller)
        {
            ex.CancellationToken.Should().Be(caller, "the caller recognises a cancellation by its own token");
            return Canceled;
        }
        catch (Exception ex) when (ex is TimeoutRejectedException || (ex.GetType() == typeof(TimeoutException) && ex.InnerException is OperationCanceledException))
        {
            return TimedOut;
        }
        catch (Exception ex) when (ex is BrokenCircuitException or CircuitOpenException)
        {
            return $"{Open} after {ex.InnerException?.GetType().Name}";
        }
        catch (Exception ex)
        {
            return $"{ex.GetType().Name} {ex.Message}";
        }
    }

    /// <summary>Runs a call that waits on no timer and names how it ended.</summary>
    public Task<string> RunAsync(Func<CancellationToken, ValueTask<int>> callback, int defaultValue = -1, CancellationToken? token = null) =>
        NameAsync(Start(callback, defaultValue, token), token);

    /// <summary>Runs a call to its end, moving the clock to each timer it waits on.</summary>
    /// <remarks>Off the test's context, so a timer runs what waits on it before the clock moves again. Not for a probe: Polly starts one on another thread, where the clock could overtake it.</remarks>
    public Task<string> RunOnClockAsync(Func<CancellationToken, ValueTask<int>> callback) =>
        Task.Run(
            async () =>
            {
                var call = Start(callback);
                while (!call.IsCompleted)
                {
                    if (!Clock.TryAdvanceToNextTimer())
                    {
                        await Task.Yield();
                    }
                }

                return await NameAsync(call);
            },
            Ct);

    public Task<int> Start(Func<CancellationToken, ValueTask<int>> callback, int defaultValue = -1, CancellationToken? token = null) =>
        Pipeline.ExecuteAsync(static (state, ct) => state(ct), callback, defaultValue, token ?? Ct).AsTask();

    /// <summary>Ends <paramref name="by"/> from now; a callback awaits it to complete asynchronously without racing the clock.</summary>
    public Task AfterAsync(TimeSpan by)
    {
        var done = new TaskCompletionSource();
        Clock.CreateTimer(_ => done.TrySetResult(), null, by, Timeout.InfiniteTimeSpan);
        return done.Task;
    }

    private ResiliencePipelineWrapper Polly(ResilienceOptions options, ILoggerFactory loggers, IDisruptionState disruption, string name)
    {
        var monitor = Substitute.For<IOptionsMonitor<ResiliencePoliciesOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(new ResiliencePoliciesOptions
        {
            Enabled = options.Enabled,
            DurationOfBreak = options.DurationOfBreak,
            ExceptionsAllowedBeforeBreaking = options.ExceptionsAllowedBeforeBreaking,
            RequestTimeout = options.RequestTimeout,
            RetryCount = options.RetryCount,
            RethrowCircuitBreakerExceptions = options.RethrowCircuitBreakerExceptions,
            DisruptionRequestTimeout = options.DisruptionRequestTimeout,
            TelemetryEnabled = false,
        });
        return new ResiliencePipelineWrapper(new ClockedResiliencePipelineFactory(loggers, null, monitor, Clock, disruption), name);
    }
}
