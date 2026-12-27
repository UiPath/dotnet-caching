namespace UiPath.Caching.Policies;

/// <summary>A failure-rate circuit breaker with the rules of the Polly package's: it opens once the last 30 s hold <paramref name="minimumCalls"/> calls and a tenth of them failed, and after <paramref name="durationOfBreak"/> lets one call through, whose end closes it or opens it again.</summary>
/// <remarks>Every call that <see cref="Enter"/> admits must report its end, or a circuit waiting on its probe stays shut. A cancelled call reports a success, as in Polly, so a cancelled probe closes the circuit and the next failures open it again. Unlike in Polly, only the probe settles a circuit that waits on it: a call admitted before the circuit opened ends as a count.</remarks>
internal sealed class CircuitBreaker(int minimumCalls, TimeSpan durationOfBreak, TimeProvider clock)
{
    private const double FailureRatio = 0.1;
    private const int Closed = 0;
    private const int Open = 1;
    private const int HalfOpen = 2;

    private static readonly TimeSpan Window = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan BucketWidth = Window / 10;

    private readonly Lock _gate = new();
    private readonly Queue<Bucket> _buckets = new();
    private volatile Bucket? _current;
    private volatile int _state;
    private volatile Exception? _lastFailure;
    private long _openedAt;
    private long _refused;
    private long _unreported;

    public enum Admission
    {
        Admitted,
        Probe,
        Refused,

        /// <summary>The first call refused since the circuit opened.</summary>
        FirstRefused,
    }

    public Exception? LastFailure => _lastFailure;

    /// <summary>Admits or refuses a call.</summary>
    /// <param name="mustRun">Admits the call in any case, as one that only counts while the circuit is open; once the break is over it is the probe like any other.</param>
    public Admission Enter(bool mustRun = false)
    {
        if (_state == Closed)
        {
            return Admission.Admitted;
        }

        lock (_gate)
        {
            if (_state == Closed)
            {
                return Admission.Admitted;
            }

            if (_state == HalfOpen || clock.GetElapsedTime(_openedAt) < durationOfBreak)
            {
                if (mustRun)
                {
                    return Admission.Admitted;
                }

                return _refused++ == 0 ? Admission.FirstRefused : Admission.Refused;
            }

            _state = HalfOpen;
            return Admission.Probe;
        }
    }

    /// <summary>Counts a call that did not fail; true when it closed the circuit, which only the <paramref name="probe"/> does.</summary>
    public bool Succeeded(bool probe)
    {
        var now = clock.GetTimestamp();

        // Without the lock: only a call that finds the circuit open or the bucket spent changes more than a count.
        if (_state == Closed && _current is { } bucket && !IsSpent(bucket, now))
        {
            Interlocked.Increment(ref bucket.Successes);
            return false;
        }

        lock (_gate)
        {
            if (!probe || _state != HalfOpen)
            {
                Interlocked.Increment(ref CurrentBucket(now).Successes);
                return false;
            }

            _state = Closed;
            EndOpenPeriod();
            _current = null;
            _buckets.Clear();
            return true;
        }
    }

    /// <summary>Counts a call that failed; true when it opened the circuit, as a failed <paramref name="probe"/> does again.</summary>
    public bool Failed(Exception failure, bool probe)
    {
        var now = clock.GetTimestamp();
        lock (_gate)
        {
            _lastFailure = failure;
            if (!probe || _state != HalfOpen)
            {
                CurrentBucket(now).Failures++;

                // A call that started before the circuit opened neither reports it again, nor extends the break, nor ends the probe.
                if (_state != Closed || !IsOverTheLimit())
                {
                    return false;
                }
            }

            _openedAt = now;
            _state = Open;
            EndOpenPeriod();
            return true;
        }
    }

    /// <summary>The calls refused in the open periods that have ended, less the first of each and those taken before.</summary>
    public long TakeUnreported()
    {
        lock (_gate)
        {
            var calls = _unreported;
            _unreported = 0;
            return calls;
        }
    }

    private void EndOpenPeriod()
    {
        _unreported += Math.Max(0, _refused - 1);
        _refused = 0;
    }

    private bool IsSpent(Bucket bucket, long now) => clock.GetElapsedTime(bucket.StartedAt, now) >= BucketWidth;

    private Bucket CurrentBucket(long now)
    {
        if (_current is not { } bucket || IsSpent(bucket, now))
        {
            bucket = new Bucket(now);
            _buckets.Enqueue(bucket);
            _current = bucket;
        }

        while (clock.GetElapsedTime(_buckets.Peek().StartedAt, now) >= Window)
        {
            _buckets.Dequeue();
        }

        return bucket;
    }

    private bool IsOverTheLimit()
    {
        var failures = 0;
        var calls = 0;
        foreach (var bucket in _buckets)
        {
            failures += bucket.Failures;
            calls += bucket.Failures + Volatile.Read(ref bucket.Successes);
        }

        return calls >= minimumCalls && failures / (double)calls >= FailureRatio;
    }

    private sealed class Bucket(long startedAt)
    {
        public int Successes;
        public int Failures;

        public long StartedAt => startedAt;
    }
}
