namespace UiPath.Caching.Policies;

/// <summary>The built-in pipeline of one scope: a circuit breaker around the retries of a command, each attempt with its own timeout, in one pooled frame. It keeps the behaviour of the Polly package's chain, down to what each step counts as a failure, except that a write is repeated only when that cannot apply it twice (<see cref="MayRepeat"/>) and that only the probe settles a circuit that waits on it.</summary>
internal sealed class DefaultResiliencePipeline : IResiliencePipeline
{
    private static readonly Action<object?> CancelSource = static source => ((CancellationTokenSource)source!).Cancel();

    private readonly ResilienceOptions _options;
    private readonly TimeProvider _clock;
    private readonly IDisruptionState? _disruptionState;
    private readonly ResilienceEvents _events;
    private readonly TimeoutSources _sources;
    private readonly CircuitBreakers? _breakers;
    private readonly TimeSpan _requestTimeout;
    private readonly int _retries;
    private readonly bool _reads;
    private readonly bool _repeatsAfterLostConnection;
    private readonly bool _passesOpenCircuit;

    public DefaultResiliencePipeline(string name, ResilienceOptions options, TimeProvider clock, ResilienceEvents events, IDisruptionState? disruptionState)
    {
        _options = options;
        _clock = clock;
        _disruptionState = disruptionState;
        _events = events;
        _sources = new TimeoutSources(clock);
        _requestTimeout = options.RequestTimeout.GetValueOrDefault();
        _retries = options.RetryCount.GetValueOrDefault();
        if (options.DurationOfBreak > TimeSpan.Zero && options.ExceptionsAllowedBeforeBreaking > 1)
        {
            _breakers = new CircuitBreakers(() => new CircuitBreaker(options.ExceptionsAllowedBeforeBreaking, options.DurationOfBreak, clock));
        }

        // Reads only: abandoning a write or an SPOP would lose data.
        _reads = string.Equals(name, ResiliencePipelineNames.Read, StringComparison.Ordinal);
        RepeatableWrites = _reads ? this : new DefaultResiliencePipeline(this, repeatsAfterLostConnection: true, passesOpenCircuit: false);
        AtMostOnceWrites = _reads ? this : new DefaultResiliencePipeline(this, repeatsAfterLostConnection: false, passesOpenCircuit: false);
        RepeatableRemovals = _reads ? this : new DefaultResiliencePipeline(this, repeatsAfterLostConnection: true, passesOpenCircuit: true);
        AtMostOnceRemovals = _reads ? this : new DefaultResiliencePipeline(this, repeatsAfterLostConnection: false, passesOpenCircuit: true);
    }

    private DefaultResiliencePipeline(DefaultResiliencePipeline write, bool repeatsAfterLostConnection, bool passesOpenCircuit)
    {
        _options = write._options;
        _clock = write._clock;
        _disruptionState = write._disruptionState;
        _events = write._events;
        _sources = write._sources;

        // A cache write is not cut short, so it takes no timer: its command sees the caller's token alone.
        _requestTimeout = TimeSpan.Zero;
        _retries = write._retries;
        _breakers = write._breakers;
        _repeatsAfterLostConnection = repeatsAfterLostConnection;
        _passesOpenCircuit = passesOpenCircuit;
        RepeatableWrites = this;
        AtMostOnceWrites = this;
        RepeatableRemovals = this;
        AtMostOnceRemovals = this;
    }

    /// <summary>This pipeline, circuits included, for a cache write that leaves the same value when it runs twice and whose answer does not depend on what the key held: a SET, a delete, an expiry. It repeats such a write after a lost connection too, since a lost one leaves an old value until its TTL. It starts no timer: a cache write is not cut short, so its command sees the caller's token alone.</summary>
    private DefaultResiliencePipeline RepeatableWrites { get; }

    /// <summary>This pipeline, circuits included, for a cache write that must not run twice: one that counts, or whose answer depends on what the key held. Like <see cref="RepeatableWrites"/> it starts no timer.</summary>
    private DefaultResiliencePipeline AtMostOnceWrites { get; }

    /// <summary><see cref="RepeatableWrites"/> for a removal, which an open circuit does not stop: one that is not sent leaves the old value until its TTL, and an event that is not sent leaves it in the memory of the other nodes.</summary>
    private DefaultResiliencePipeline RepeatableRemovals { get; }

    /// <summary><see cref="AtMostOnceWrites"/> for a removal, which an open circuit does not stop either.</summary>
    private DefaultResiliencePipeline AtMostOnceRemovals { get; }

    public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
        ExecuteAsync(static (callback, token) => callback(token), callback, defaultValue, cancellationToken);

    /// <exception cref="TimeoutException">An attempt ran past its timeout. The client's own timeouts keep their type.</exception>
    /// <exception cref="CircuitOpenException">The circuit is open and the options ask for the exception.</exception>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var breaker = _breakers?.Get(defaultValue);
        var admission = breaker?.Enter(_passesOpenCircuit) ?? CircuitBreaker.Admission.Admitted;
        if (admission is CircuitBreaker.Admission.Refused or CircuitBreaker.Admission.FirstRefused)
        {
            Refuse(breaker!, first: admission == CircuitBreaker.Admission.FirstRefused);
            return defaultValue;
        }

        TResult result;
        try
        {
            // Inside, so a logger that throws still ends the probe.
            if (admission == CircuitBreaker.Admission.Probe)
            {
                _events.CircuitHalfOpened();
            }

            var attempt = 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var timeout = ResolveTimeout();
                var source = RentSource(timeout);
                CancellationTokenRegistration caller = default;
                var linked = false;
                try
                {
                    result = await Start(callback, state, source, timeout, cancellationToken, ref caller, ref linked).ConfigureAwait(false);
                    break;
                }
                catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
                {
                    if (ex.CancellationToken == cancellationToken)
                    {
                        throw;
                    }

                    // The callback saw the attempt's token; the caller recognises its own.
                    throw new OperationCanceledException(ex.Message, ex, cancellationToken);
                }
                catch (OperationCanceledException ex) when (source is { IsCancellationRequested: true })
                {
                    // Not retried: the abandoned read is still in flight.
                    _events.TimedOut(timeout);
                    throw new TimeoutException($"The operation didn't complete within the allowed timeout of '{timeout}'.", ex);
                }
                catch (Exception ex) when (attempt < _retries && MayRepeat(ex) && !cancellationToken.IsCancellationRequested)
                {
                    _events.Retried(attempt);
                }
                finally
                {
                    Release(source, linked, caller);
                }

                cancellationToken.ThrowIfCancellationRequested();
                await Backoff(attempt, cancellationToken).ConfigureAwait(false);
                attempt++;
            }
        }
        catch (Exception ex) when (breaker is not null)
        {
            CountFailure(breaker, admission, ex, cancellationToken);
            throw;
        }

        CountSuccess(breaker, admission);
        return result;
    }

    /// <summary><see cref="RepeatableWrites"/> of the built-in pipeline; any other pipeline decides on its own what it repeats.</summary>
    internal static IResiliencePipeline ForRepeatableWrites(IResiliencePipeline pipeline) =>
        pipeline is DefaultResiliencePipeline builtIn ? builtIn.RepeatableWrites : pipeline;

    /// <summary><see cref="AtMostOnceWrites"/> of the built-in pipeline; any other pipeline is used as it is.</summary>
    internal static IResiliencePipeline ForAtMostOnceWrites(IResiliencePipeline pipeline) =>
        pipeline is DefaultResiliencePipeline builtIn ? builtIn.AtMostOnceWrites : pipeline;

    /// <summary>The form of the built-in pipeline for a removal, or for the event that tells other nodes of a change, which an open circuit does not stop; any other pipeline is used as it is.</summary>
    /// <param name="repeatable">Whether the removal may run twice, as a delete may whose answer does not depend on what the key held.</param>
    internal static IResiliencePipeline ForRemovals(IResiliencePipeline pipeline, bool repeatable) => pipeline switch
    {
        DefaultResiliencePipeline builtIn when repeatable => builtIn.RepeatableRemovals,
        DefaultResiliencePipeline builtIn => builtIn.AtMostOnceRemovals,
        _ => pipeline,
    };

    /// <summary>Whether another attempt is safe. A read always is. A write is when the failed attempt never ran; one that leaves the same value when it runs twice also is after a lost connection. A client timeout on a live connection is never one: the server most likely runs the command, and a second one could undo what another node wrote since.</summary>
    private bool MayRepeat(Exception ex) =>
        _reads || RedisUtils.NeverRan(ex) || (_repeatsAfterLostConnection && ex is RedisConnectionException);

    private void Refuse(CircuitBreaker breaker, bool first)
    {
        if (_options.RethrowCircuitBreakerExceptions)
        {
            throw new CircuitOpenException(breaker.LastFailure);
        }

        // The rest of the calls the open circuit refuses are counted and reported once, as it closes or opens again.
        if (first)
        {
            _events.Fallback(1);
        }
    }

    private void ReportRefused(CircuitBreaker breaker)
    {
        var calls = breaker.TakeUnreported();
        if (calls > 0 && !_options.RethrowCircuitBreakerExceptions)
        {
            _events.Fallback(calls);
        }
    }

    private CancellationTokenSource? RentSource(TimeSpan timeout) => timeout > TimeSpan.Zero ? _sources.Rent() : null;

    /// <summary>Starts the callback of one attempt. Only a callback that is still pending gets the timer and the caller's token, which <paramref name="caller"/> and <paramref name="linked"/> then record.</summary>
    private ValueTask<TResult> Start<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, CancellationTokenSource? source, TimeSpan timeout, CancellationToken cancellationToken, ref CancellationTokenRegistration caller, ref bool linked)
    {
        var token = source?.Token ?? cancellationToken;
        var start = source is null ? 0 : _clock.GetTimestamp();
#pragma warning disable CA2012 // the call is awaited once by the caller, either itself or inside the race that takes it over
        var pending = callback(state, token);

        // A callback that ended at once needs neither a timer nor the caller's token.
        if (pending.IsCompleted)
        {
            return pending;
        }

        if (source is not null)
        {
            linked = cancellationToken.CanBeCanceled;
            Link(source, timeout, start, cancellationToken, ref caller);
        }

        // The timeout is cooperative, and the Redis client takes no token.
        return _reads ? CancellationRace<TResult>.Run(pending, token) : pending;
#pragma warning restore CA2012
    }

    /// <summary>Ties the source of a pending call to the caller's token and to the timer.</summary>
    private void Link(CancellationTokenSource source, TimeSpan timeout, long start, CancellationToken cancellationToken, ref CancellationTokenRegistration caller)
    {
        try
        {
            caller = cancellationToken.UnsafeRegister(CancelSource, source);
            _sources.Arm(source, timeout, start);
        }
        catch (AggregateException)
        {
            // A cancellation that is already due runs the handlers of the callback here. One that throws must not
            // leave its call unawaited and sent again: the call is awaited and ends as cancelled or timed out.
        }
    }

    private void Release(CancellationTokenSource? source, bool linked, CancellationTokenRegistration caller)
    {
        // A caller whose cancellation is running now still holds the source, so it is left to it.
        if (source is not null && (!linked || caller.Unregister()))
        {
            _sources.Return(source);
        }
    }

    /// <summary>The wait before the next attempt; the first retry follows at once.</summary>
    private Task Backoff(int attempt, CancellationToken cancellationToken) =>
        attempt > 0 ? Task.Delay(TimeSpan.FromMilliseconds(attempt * 100d), _clock, cancellationToken) : Task.CompletedTask;

    private void CountFailure(CircuitBreaker breaker, CircuitBreaker.Admission admission, Exception ex, CancellationToken cancellationToken)
    {
        if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            CountSuccess(breaker, admission);
        }
        else if (breaker.Failed(ex, admission == CircuitBreaker.Admission.Probe))
        {
            ReportRefused(breaker);
            _events.CircuitOpened(_options.DurationOfBreak);
        }
    }

    private void CountSuccess(CircuitBreaker? breaker, CircuitBreaker.Admission admission)
    {
        if (breaker?.Succeeded(admission == CircuitBreaker.Admission.Probe) == true)
        {
            ReportRefused(breaker);
            _events.CircuitClosed();
        }
    }

    private TimeSpan ResolveTimeout()
    {
        // Asked for each attempt, as a window can open at any time. Announced windows only: the Azure probe run outlasts the maintenance.
        if (_requestTimeout <= TimeSpan.Zero || _disruptionState?.SuggestedTimeout is not { } suggested)
        {
            return _requestTimeout;
        }

        var widened = _options.DisruptionRequestTimeout ?? suggested;
        return widened > _requestTimeout ? widened : _requestTimeout;
    }
}
