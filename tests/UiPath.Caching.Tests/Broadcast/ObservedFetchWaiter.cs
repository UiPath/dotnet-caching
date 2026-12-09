using System.Reflection;
using System.Threading.Channels;

namespace UiPath.Caching.Tests.Broadcast;

internal sealed class ObservedFetchWaiter(IFetchWaiter inner) : IFetchWaiter
{
    private readonly IFetchWaiter _inner = inner;
    private readonly object _gate = new();
    private readonly List<(int Version, bool Read, TaskCompletionSource Done)> _nextIdle = [];
    private readonly Channel<bool> _idle = Channel.CreateUnbounded<bool>();

    private int _requested;
    private Task? _waiting;

    public ObservedFetchWaiter(TimeSpan pollInterval, TimeProvider clock)
        : this(new SignalingFetchWaiter(pollInterval, timeProvider: clock))
    {
    }

    public bool ObservesReads => _inner.ObservesReads;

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
        return observer;
    }

    public Task NextIdleAsync()
    {
        lock (_gate)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _nextIdle.Add((++_requested, false, done));
            return done.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
    }

    public async Task WaitForIdleAsync() => await _idle.Reader.ReadAsync(TestContext.Current.CancellationToken);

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
            return done.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
    }

    public Task WaitAsync(CancellationToken cancellationToken) => BeginWait(() => _inner.WaitAsync(cancellationToken));

    public Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken) => BeginWait(() => _inner.WaitAsync(timeout, cancellationToken));

    public void Signal() => _inner.Signal();

    public DoorbellHealth ObserveRead(bool fromOthers) => _inner.ObserveRead(fromOthers);

    public void Dispose() => _inner.Dispose();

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
                if (_nextIdle.Exists(item => item.Read && item.Version > version))
                {
                    // A read was asked for while this wait began, and its signal may have ended an earlier wait: one more ends this one.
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
