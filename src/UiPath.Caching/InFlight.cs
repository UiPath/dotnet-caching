using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;

namespace UiPath.Caching;

/// <summary>One run of the work per key at a time: concurrent callers for the same key join the run in progress and share its result or its failure.</summary>
internal sealed class InFlight<TKey, TResult>(IEqualityComparer<TKey>? comparer = null)
    where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, Flight> _flights = new ConcurrentDictionary<TKey, Flight>(comparer);

    /// <summary>Runs in the table, for tests.</summary>
    internal int Count => _flights.Count;

    public ValueTask<TResult> RunAsync<TState>(TKey key, TState state, Func<TState, IInFlightRun, ValueTask<TResult>> work, CancellationToken token) =>
        RunAsync(key, state, work, token, out _);

    /// <summary>As the overload without it, also handing back the run, so a caller can read what the work recorded on it once the task completes.</summary>
    public ValueTask<TResult> RunAsync<TState>(TKey key, TState state, Func<TState, IInFlightRun, ValueTask<TResult>> work, CancellationToken token, out IInFlightRun run) =>
        StartOrJoin(key, state, work, workEnds: false, token, out _, out run);

    /// <summary>As <see cref="RunAsync{TState}(TKey, TState, Func{TState, IInFlightRun, ValueTask{TResult}}, CancellationToken)"/>, for work that ends the run itself (see <see cref="IInFlightEnd{TResult}"/>): the caller that started it then awaits the work's own task, with no task of the run between, and <paramref name="started"/> tells it so.</summary>
    public ValueTask<TResult> StartOrJoinAsync<TState>(TKey key, TState state, Func<TState, IInFlightEnd<TResult>, ValueTask<TResult>> work, CancellationToken token, out bool started) =>
        StartOrJoinAsync(key, state, work, token, out started, out _);

    /// <summary>As <see cref="StartOrJoinAsync{TState}(TKey, TState, Func{TState, IInFlightEnd{TResult}, ValueTask{TResult}}, CancellationToken, out bool)"/>, also handing back the run, so a caller can read what the work recorded on it once the task completes.</summary>
    public ValueTask<TResult> StartOrJoinAsync<TState>(TKey key, TState state, Func<TState, IInFlightEnd<TResult>, ValueTask<TResult>> work, CancellationToken token, out bool started, out IInFlightRun run) =>
        StartOrJoin(key, state, work, workEnds: true, token, out started, out run);

    /// <summary>As <see cref="RunAsync{TState}(TKey, TState, Func{TState, IInFlightRun, ValueTask{TResult}}, CancellationToken)"/>, for work that runs a caller's generator: a caller that joined a run that ended cancelled runs again under <see cref="CancelledLoadRetry"/>.</summary>
    public ValueTask<TResult> RunOrRetryAsync<TState>(TKey key, TState state, Func<TState, IInFlightRun, ValueTask<TResult>> work, CancellationToken token)
    {
        var pending = StartOrJoin(key, state, work, workEnds: false, token, out var started, out var run);
        return started || pending.IsCompletedSuccessfully ? pending : ValueOfAsync(RetryAsync(pending, run, key, state, work, workEnds: false, token));
    }

    /// <summary>As <see cref="RunOrRetryAsync"/>, for work that ends the run itself.</summary>
    public ValueTask<TResult> StartOrJoinOrRetryAsync<TState>(TKey key, TState state, Func<TState, IInFlightEnd<TResult>, ValueTask<TResult>> work, CancellationToken token)
    {
        var pending = StartOrJoinAsync(key, state, work, token, out var started, out var run);
        return started || pending.IsCompletedSuccessfully ? pending : ValueOfAsync(WaitOrRetryAsync(pending, run, key, state, work, token));
    }

    /// <summary>Waits for a run <see cref="StartOrJoinAsync{TState}(TKey, TState, Func{TState, IInFlightEnd{TResult}, ValueTask{TResult}}, CancellationToken, out bool, out IInFlightRun)"/> joined, running again under <see cref="CancelledLoadRetry"/>; the value comes with the run it is from.</summary>
    public ValueTask<(TResult Value, IInFlightRun Run)> WaitOrRetryAsync<TState>(ValueTask<TResult> joined, IInFlightRun run, TKey key, TState state, Func<TState, IInFlightEnd<TResult>, ValueTask<TResult>> work, CancellationToken token) =>
        RetryAsync(joined, run, key, state, work, workEnds: true, token);

    /// <summary>Joins the run in progress for <paramref name="key"/>; false when none is, starting nothing. The caller that stops waiting for any reason other than its token must <see cref="Joined.Withdraw"/>, or it keeps counting as a waiter.</summary>
    public bool TryJoin(TKey key, CancellationToken token, [NotNullWhen(true)] out Joined? joined)
    {
        token.ThrowIfCancellationRequested();
        if (_flights.TryGetValue(key, out var running) && running.TryJoin())
        {
            joined = new Joined(running);
            joined.Result = WaitAsync(running, joined, token).AsTask();
            return true;
        }

        joined = null;
        return false;
    }

    /// <summary>Takes the key for work the caller runs itself, for several keys at once; false when a run holds it. Callers can join it, and it ends only through the reservation.</summary>
    public bool TryReserve(TKey key, [NotNullWhen(true)] out IInFlightEnd<TResult>? reservation)
    {
        var flight = new Flight(this, key, reserved: true);
        if (_flights.TryAdd(key, flight))
        {
            reservation = flight;
            return true;
        }

        flight.Dispose();
        reservation = null;
        return false;
    }

    /// <summary>As <see cref="TryReserve"/>, with a lookup of the key first, so a caller that finds a run allocates none. For a caller whose token cannot cancel and that runs the work itself.</summary>
    public bool TryStart(TKey key, [NotNullWhen(true)] out IInFlightEnd<TResult>? run)
    {
        if (_flights.ContainsKey(key))
        {
            run = null;
            return false;
        }

        return TryReserve(key, out run);
    }

    /// <summary>When each run in progress ends, for tests.</summary>
    internal Task[] Completions() => [.. _flights.Values.Select(f => f.Completion)];

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private static async ValueTask<TResult> ValueOfAsync(ValueTask<(TResult Value, IInFlightRun Run)> joined) => (await joined.ConfigureAwait(false)).Value;

    private static ValueTask<TResult> Wait(Flight flight, bool started, CancellationToken token)
    {
        // The caller that started the work waits on the work itself: the shared task would resume it through a thread-pool hop.
        // A joiner has no work of its own to wait on, and neither has a starter whose work succeeded before it first yielded.
        var ownWork = started ? flight.Starter : null;
        if (ownWork is null)
        {
            return WaitAsync(flight, joined: null, token);
        }

        return token.CanBeCanceled ? WaitStarterCancellableAsync(flight, ownWork, token) : new ValueTask<TResult>(ownWork);
    }

    private static ValueTask<TResult> WaitAsync(Flight flight, Joined? joined, CancellationToken token)
    {
        // A run that finished before its caller came to wait needs no task.
        if (flight.TryGetValue(out var value))
        {
            return new ValueTask<TResult>(value);
        }

        return token.CanBeCanceled ? WaitCancellableAsync(flight, joined, token) : new ValueTask<TResult>(flight.Result);
    }

    private static async ValueTask<TResult> WaitCancellableAsync(Flight flight, Joined? joined, CancellationToken token)
    {
        try
        {
            return await flight.Result.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Left here rather than from a token callback: WaitAsync's own callback can resume this caller before a registration of ours would run.
            if (joined is null)
            {
                flight.Leave();
            }
            else
            {
                joined.Withdraw();
            }

            throw;
        }
    }

    private static async ValueTask<TResult> WaitStarterCancellableAsync(Flight flight, Task<TResult> own, CancellationToken token)
    {
        try
        {
            return await own.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The run goes on for the callers that joined it, and a failure of it that nothing awaits any more is observed.
            own.Forget();
            flight.Leave();
            throw;
        }
    }

    private ValueTask<TResult> StartOrJoin<TState>(TKey key, TState state, Func<TState, Flight, ValueTask<TResult>> work, bool workEnds, CancellationToken token, out bool started, out IInFlightRun run)
    {
        // A caller cancelled before it arrives starts no work and joins none.
        token.ThrowIfCancellationRequested();
        var flight = Join(key, state, work, token.CanBeCanceled, workEnds, out started);
        run = flight;
        return Wait(flight, started, token);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<(TResult Value, IInFlightRun Run)> RetryAsync<TState>(ValueTask<TResult> joined, IInFlightRun run, TKey key, TState state, Func<TState, Flight, ValueTask<TResult>> work, bool workEnds, CancellationToken token)
    {
        var retry = default(CancelledLoadRetry);
        var started = false;
        while (true)
        {
            try
            {
                return (await joined.ConfigureAwait(false), run);
            }
            catch (Exception ex) when (!started && retry.Allows(ex, token))
            {
                retry = retry.Next();
            }

            // A run leaves the table before its callers see how it ended, so this finds a newer one or none.
            joined = StartOrJoin(key, state, work, workEnds, token, out started, out run);
        }
    }

    // The work's second parameter is the flight itself, under whichever of its interfaces the caller's delegate names.
    private Flight Join<TState>(TKey key, TState state, Func<TState, Flight, ValueTask<TResult>> work, bool starterCanCancel, bool workEnds, out bool startedHere)
    {
        startedHere = false;
        while (true)
        {
            if (_flights.TryGetValue(key, out var running))
            {
                if (running.TryJoin())
                {
                    return running;
                }

                // Every caller has left it, so it may be cancelled: start a fresh one.
                _flights.TryRemove(new KeyValuePair<TKey, Flight>(key, running));
                continue;
            }

            // A starter that cannot cancel never leaves, so nothing can cancel the run, and it needs no source.
            var started = new Flight(this, key, cancellable: starterCanCancel);
            if (_flights.TryAdd(key, started))
            {
                started.Run(state, work, workEnds);
                startedHere = true;
                return started;
            }

            started.Dispose();
        }
    }

    /// <summary>A caller waiting on a run it did not start, which can stop waiting without cancelling its token.</summary>
    internal sealed class Joined
    {
        private readonly Flight _flight;
        private int _left;

        internal Joined(Flight flight) => _flight = flight;

        public Task<TResult> Result { get; internal set; } = null!;

        /// <summary>Stops counting as a waiter, once; the run is cancelled when none is left.</summary>
        public void Withdraw()
        {
            if (Interlocked.Exchange(ref _left, 1) == 0)
            {
                _flight.Leave();
            }
        }
    }

    internal sealed class Flight(InFlight<TKey, TResult> owner, TKey key, bool reserved = false, bool cancellable = true) : IInFlightEnd<TResult>, IDisposable
    {
        private readonly CancellationTokenSource? _cancellation = reserved || !cancellable ? null : new();
        private int _waiting = 1;
        private TaskCompletionSource<TResult>? _source;
        private int _state;
        private TResult? _value;
        private Exception? _failure;
        private CancellationToken _canceledBy;

        private enum Outcome
        {
            Running,
            Succeeded,
            Failed,
            Canceled,
        }

        /// <summary>The run's task, made when a caller first needs one: a run that finishes before its starter waits never builds it.</summary>
        public Task<TResult> Result
        {
            get
            {
#pragma warning disable S2551 // the run locks on itself by design: internal, sealed and never shared, and a lock object would cost an allocation per run
                lock (this)
#pragma warning restore S2551
                {
                    if (_source is null)
                    {
                        _source = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
                        if (Current != Outcome.Running)
                        {
                            Publish(_source);
                        }
                    }

                    return _source.Task;
                }
            }
        }

        public Task Completion => Result;

        public bool IsCompleted => Current != Outcome.Running;

        /// <summary>True once every caller has left: the work no longer has anyone to commit for.</summary>
        public bool IsAbandoned => !reserved && Volatile.Read(ref _waiting) == 0;

        public CancellationToken Token => _cancellation?.Token ?? default;

        /// <summary>The work as its starter awaits it, ending with the work's own failure; null when the work succeeded before it first yielded.</summary>
        public Task<TResult>? Starter { get; private set; }

        public DateTimeOffset? Expiration { get; set; }

        public bool ExpirationUnread { get; set; }

        private Outcome Current => (Outcome)Volatile.Read(ref _state);

        /// <summary>The value of a run that has already succeeded.</summary>
        public bool TryGetValue([MaybeNullWhen(false)] out TResult value)
        {
            if (Current == Outcome.Succeeded)
            {
                value = _value!;
                return true;
            }

            value = default;
            return false;
        }

        /// <summary>False once every caller has left, since the work may already be cancelled.</summary>
        public bool TryJoin()
        {
            if (reserved)
            {
                return true;
            }

#pragma warning disable S2551 // the run locks on itself by design: internal, sealed and never shared, and a lock object would cost an allocation per run
            lock (this)
#pragma warning restore S2551
            {
                if (_waiting == 0)
                {
                    return false;
                }

                _waiting++;
                return true;
            }
        }

        public void Leave()
        {
            if (reserved)
            {
                return;
            }

#pragma warning disable S2551 // the run locks on itself by design: internal, sealed and never shared, and a lock object would cost an allocation per run
            lock (this)
#pragma warning restore S2551
            {
                if (--_waiting > 0)
                {
                    return;
                }

                // Out of the table now, not when the work ends: work that ignores its token would otherwise hold the entry.
                owner._flights.TryRemove(new KeyValuePair<TKey, Flight>(key, this));
            }

            try
            {
                _cancellation?.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // The work finished first.
            }
        }

        public bool TryCommit<TArg>(TArg arg, Action<TArg> commit)
        {
            // Under the gate Leave takes, so work every caller has left cannot commit after a fresh run has started.
#pragma warning disable S2551 // the run locks on itself by design: internal, sealed and never shared, and a lock object would cost an allocation per run
            lock (this)
#pragma warning restore S2551
            {
                if (_waiting == 0)
                {
                    return false;
                }

                commit(arg);
                return true;
            }
        }

        public void Dispose() => _cancellation?.Dispose();

        void IInFlightEnd<TResult>.Complete(TResult result) => Finish(result, null);

        void IInFlightEnd<TResult>.Fail(Exception failure) => Finish(default!, failure);

        /// <summary>Starts the work. One that succeeds before it first yields completes here, without the state machine an async method would build.</summary>
        public void Run<TState>(TState state, Func<TState, Flight, ValueTask<TResult>> work, bool workEnds)
        {
            ValueTask<TResult> pending;
            try
            {
                pending = work(state, this);
            }
            catch (Exception ex)
            {
                Finish(default!, ex);
                return;
            }

            if (pending.IsCompletedSuccessfully)
            {
                // Work that ends the run has ended it already; a second Finish settles nothing.
                Finish(pending.Result, null);
                return;
            }

            Starter = workEnds ? pending.AsTask() : FinishAsync(pending);
        }

        private async Task<TResult> FinishAsync(ValueTask<TResult> pending)
        {
            TResult result = default!;
            Exception? failure = null;
            try
            {
                result = await pending.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            Finish(result, failure);
            if (failure is not null)
            {
                ExceptionDispatchInfo.Capture(failure).Throw();
            }

            return result;
        }

        private void Finish(TResult result, Exception? failure)
        {
            // Work that ended the run itself has already taken it out of the table and settled it.
            if (Current != Outcome.Running)
            {
                return;
            }

            // Out of the table before anyone sees the outcome, so a caller that arrives next starts a fresh run. Idempotent: Settle keeps the first outcome.
            owner._flights.TryRemove(new KeyValuePair<TKey, Flight>(key, this));
            if (failure is OperationCanceledException && _cancellation is { IsCancellationRequested: true })
            {
                Settle(Outcome.Canceled, default, failure);
            }
            else if (failure is not null)
            {
                Settle(Outcome.Failed, default, failure);
            }
            else
            {
                Settle(Outcome.Succeeded, result, null);
            }

            Dispose();
        }

        private void Settle(Outcome outcome, TResult? value, Exception? failure)
        {
#pragma warning disable S2551 // the run locks on itself by design: internal, sealed and never shared, and a lock object would cost an allocation per run
            lock (this)
#pragma warning restore S2551
            {
                if (Current != Outcome.Running)
                {
                    return;
                }

                _value = value;
                _failure = failure;
                _canceledBy = outcome == Outcome.Canceled ? _cancellation?.Token ?? default : default;
                Volatile.Write(ref _state, (int)outcome);
                if (_source is not null)
                {
                    Publish(_source);
                }
            }
        }

        private void Publish(TaskCompletionSource<TResult> source)
        {
            switch (Current)
            {
                case Outcome.Succeeded:
                    source.TrySetResult(_value!);
                    break;
                case Outcome.Canceled:
                    source.TrySetCanceled(_canceledBy);
                    break;
                default:
                    source.TrySetException(_failure!);

                    // Every caller may have left already, leaving nothing to observe the failure.
                    source.Task.Forget();
                    break;
            }
        }
    }
}
