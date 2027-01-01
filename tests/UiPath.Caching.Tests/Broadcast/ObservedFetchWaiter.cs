using System.Globalization;
using System.Reflection;
using System.Text;
using System.Threading.Channels;

namespace UiPath.Caching.Tests.Broadcast;

internal sealed class ObservedFetchWaiter(IFetchWaiter inner) : IFetchWaiter
{
    /// <summary>The longest a test waits for the reader, so a regression fails instead of hanging.</summary>
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);
    private static readonly CompositeFormat NotIdle = CompositeFormat.Parse("The topic's reader did not wait again within {0} s of the request: it is stuck in a read or never woke.");
    private static readonly CompositeFormat NoIdleSignal = CompositeFormat.Parse("The topic's reader did not wait within {0} s.");

    private readonly IFetchWaiter _inner = inner;
    private readonly Lock _gate = new();
    private readonly List<(int Version, bool Read, TaskCompletionSource Done)> _nextIdle = [];
    private readonly Channel<bool> _idle = Channel.CreateUnbounded<bool>();

    private int _requested;
    private int _reads;
    private Task? _waiting;

    public ObservedFetchWaiter(TimeSpan pollInterval, TimeProvider clock)
        : this(new SignalingFetchWaiter(pollInterval, timeProvider: clock))
    {
    }

    public bool ObservesReads => _inner.ObservesReads;

    public bool DoorbellLive => _inner.DoorbellLive;

    public bool PollRanOut => _inner.PollRanOut;

    /// <summary>Whether the reader is in a wait that nothing has ended.</summary>
    public bool Idle
    {
        get
        {
            lock (_gate)
            {
                return _waiting is { IsCompleted: false };
            }
        }
    }

    /// <summary>How many reads of new entries the reader began.</summary>
    public int Reads => Volatile.Read(ref _reads);

    /// <summary>How many requests the reader has not answered yet.</summary>
    public int Unanswered
    {
        get
        {
            lock (_gate)
            {
                return _nextIdle.Count;
            }
        }
    }

    public static ObservedFetchWaiter Attach(RedisStreamsTopic<ICacheEvent> topic)
    {
        const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
        var subscriber = typeof(RedisStreamsTopic<ICacheEvent>).GetField("_subscriber", fields)!.GetValue(topic)!;
        var field = subscriber.GetType().GetField("_waiter", fields)!;
        var observer = new ObservedFetchWaiter((SignalingFetchWaiter)field.GetValue(subscriber)!);
        field.SetValue(subscriber, observer);
        observer.TakeOver();
        return observer;
    }

    /// <summary>Ends a wait the reader began on the inner waiter before this one was in place: this one cannot see it, and a clock step can come before its timer. The reader reads once more and waits here.</summary>
    public void TakeOver() => _inner.Signal();

    public Task NextIdleAsync()
    {
        lock (_gate)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _nextIdle.Add((++_requested, false, done));
            return BoundedAsync(done.Task, NotIdle);
        }
    }

    public Task WaitForIdleAsync() => BoundedAsync(_idle.Reader.ReadAsync(TestContext.Current.CancellationToken).AsTask(), NoIdleSignal);

    /// <summary>Wakes the reader and ends once it waits again after a read that began after this call, with no signal left.</summary>
    public Task ReadAsync()
    {
        lock (_gate)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var version = _requested + 1;
            _nextIdle.Add((version, true, done));
            _inner.Signal();
            // Counted only once the signal is out: a wait that began before it is ended by it, so it is not the idle one.
            _requested = version;
            return BoundedAsync(done.Task, NotIdle);
        }
    }

    public void ReadStarting()
    {
        Interlocked.Increment(ref _reads);
        _inner.ReadStarting();
    }

    public Task WaitAsync(CancellationToken cancellationToken) => BeginWait(() => _inner.WaitAsync(cancellationToken));

    public Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken) => BeginWait(() => _inner.WaitAsync(timeout, cancellationToken));

    public void Signal() => _inner.Signal();

    public DoorbellHealth ObserveRead(bool fromOthers) => _inner.ObserveRead(fromOthers);

    public void Dispose() => _inner.Dispose();

    private static async Task BoundedAsync(Task task, CompositeFormat failure)
    {
        try
        {
            await task.WaitAsync(WaitBound, TestContext.Current.CancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException(string.Format(CultureInfo.InvariantCulture, failure, WaitBound.TotalSeconds), ex);
        }
    }

    private Task BeginWait(Func<Task> start)
    {
        var version = Volatile.Read(ref _requested);
        var wait = start();
        if (!wait.IsCompleted)
        {
            _idle.Writer.TryWrite(true);
            lock (_gate)
            {
                _waiting = wait;
                if (_nextIdle.Exists(item => item.Version > version))
                {
                    // A request came while this wait began. A read's signal may have ended an earlier wait, and the caller's
                    // own step, such as a clock advance, may have come before this wait's timer: one more signal ends this one.
                    _inner.Signal();
                }
                else
                {
                    _nextIdle.RemoveAll(item => item.Version <= version && item.Done.TrySetResult());
                }
            }
        }
        return wait;
    }
}
