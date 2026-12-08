using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The source breaker of an instance move. Closed, it admits every source command. It opens after <see cref="InstanceSourceBreakerOptions.SrcDownBreaker"/>
/// source failures within the window and stays open for <see cref="InstanceSourceBreakerOptions.SrcDownOpenFor"/>. Then one probe runs, half open:
/// success closes it, failure opens it again. Open or half open, no source command is admitted except the probe, and origin loads are capped.
/// </summary>
internal sealed class InstanceSourceBreaker
{
    private const string ReadOnlyReply = "READONLY";
    private static readonly string[] Unavailable = ["LOADING", "MASTERDOWN", "CLUSTERDOWN", "OOM", "BUSY", "NOSCRIPT"];

    private readonly InstanceSourceBreakerOptions _options;
    private readonly TimeProvider _time;
    private readonly Func<CancellationToken, Task> _probe;
    private readonly Func<bool>? _connected;
    private readonly long[] _failures;
    private readonly TimeSpan _openFor;
    private readonly Lock _gate = new();
    private int _next;
    private int _count;
    private long _openUntil;
    private int _origins;
    private volatile SourceBreakerState _state;

    /// <param name="probe">One source command; it closes the breaker when it completes and opens it again when it fails.</param>
    /// <param name="connected">Whether the source connection is connected; a disconnected source is unhealthy whatever the breaker shows.</param>
    internal InstanceSourceBreaker(InstanceSourceBreakerOptions options, TimeProvider time, Func<CancellationToken, Task> probe, Func<bool>? connected = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(probe);
        options.Validate();
        _options = options;
        _time = time;
        _probe = probe;
        _connected = connected;
        _openFor = options.SrcDownOpenFor;
        _failures = new long[options.SrcDownBreaker];
    }

    internal SourceBreakerState State => _state;

    /// <summary>Runs each time the breaker takes its lock, for tests.</summary>
    internal Action? GateEntered { get; init; }

    /// <summary>The last probe, which ends within <see cref="InstanceSourceBreakerOptions.SrcDownOpenFor"/> on the injected clock.</summary>
    internal Task Probing { get; private set; } = Task.CompletedTask;

    /// <summary>Whether a failure means the source is down: no connection, no answer, or a server that replies it cannot serve.</summary>
    internal static bool CountsAsDown(Exception exception) => exception switch
    {
        RedisConnectionException or TimeoutException => true,
        RedisServerException => StartsWithAny(exception.Message, Unavailable),
        _ => false,
    };

    /// <summary>Whether a side did not take the command: it counts as down, or it replies READONLY, as a replica does after a failover.</summary>
    internal static bool LeavesSideUnanswered(Exception exception) =>
        CountsAsDown(exception) || (exception is RedisServerException && exception.Message.StartsWith(ReadOnlyReply, StringComparison.OrdinalIgnoreCase));

    /// <summary>Whether a source command may be sent: the breaker is closed and the connection is up. An open breaker whose time is over starts its probe.</summary>
    internal bool Admits()
    {
        var state = _state;
        if (state == SourceBreakerState.Closed)
        {
            return _connected?.Invoke() != false;
        }

        // A refused write reads the open time without the lock; only the one that finds it over takes the lock to start the probe.
        if (state == SourceBreakerState.Open && _time.GetTimestamp() >= Volatile.Read(ref _openUntil))
        {
            StartProbeIfDue();
        }

        return false;
    }

    /// <summary>Counts one source failure: a command the source did not answer.</summary>
    internal void Failed()
    {
        using (EnterGate())
        {
            if (_state != SourceBreakerState.Closed)
            {
                return;
            }

            var now = _time.GetTimestamp();
            _failures[_next] = now;
            _next = (_next + 1) % _failures.Length;
            _count = Math.Min(_count + 1, _failures.Length);
            var oldest = _failures[_next];
            if (_count == _failures.Length && _time.GetElapsedTime(oldest, now) <= _options.SrcDownWindow)
            {
                OpenLocked(now);
            }
        }
    }

    /// <summary>Takes one origin load; false when <see cref="InstanceSourceBreakerOptions.SrcDownOriginCap"/> are running.</summary>
    /// <remarks>The cap counts whenever it is called: a read takes it only while the breaker is not closed. A true answer must be followed by <see cref="ExitOrigin"/>.</remarks>
    internal bool TryEnterOrigin()
    {
        if (Interlocked.Increment(ref _origins) <= _options.SrcDownOriginCap)
        {
            return true;
        }

        Interlocked.Decrement(ref _origins);
        return false;
    }

    /// <summary>Ends an origin load that <see cref="TryEnterOrigin"/> admitted.</summary>
    internal void ExitOrigin() => Interlocked.Decrement(ref _origins);

    private static bool StartsWithAny(string message, string[] codes)
    {
        for (var i = 0; i < codes.Length; i++)
        {
            if (message.StartsWith(codes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private Lock.Scope EnterGate()
    {
        GateEntered?.Invoke();
        return _gate.EnterScope();
    }

    private void StartProbeIfDue()
    {
        using (EnterGate())
        {
            if (_state != SourceBreakerState.Open || _time.GetTimestamp() < _openUntil)
            {
                return;
            }

            _state = SourceBreakerState.HalfOpen;
        }

        Probing = ProbeAsync();
    }

    private async Task ProbeAsync()
    {
        bool answered;
        try
        {
            using var deadline = new CancellationTokenSource(_openFor, _time);
            await _probe(deadline.Token).WaitAsync(_openFor, _time).ConfigureAwait(false);
            answered = true;
        }
        catch (Exception)
        {
            // A probe that fails for any reason, or does not answer within the open period, leaves the source unhealthy for another period.
            answered = false;
        }

        using (EnterGate())
        {
            if (answered)
            {
                _count = 0;
                _next = 0;
                _state = SourceBreakerState.Closed;
            }
            else
            {
                OpenLocked(_time.GetTimestamp());
            }
        }
    }

    private void OpenLocked(long now)
    {
        Volatile.Write(ref _openUntil, now + (long)(_openFor.TotalSeconds * _time.TimestampFrequency));
        _state = SourceBreakerState.Open;
    }
}
