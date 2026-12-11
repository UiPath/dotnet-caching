using System.Runtime.CompilerServices;

namespace UiPath.Caching.Migration;

/// <summary>One timer for the node's outstanding publishes. Every request uses the node's source timeout.</summary>
internal sealed class PublishTimeouts(TimeProvider clock) : IDisposable
{
    private static readonly TimeSpan MaxTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly Lock _gate = new();
    private readonly LinkedList<Pending> _waiting = [];
    private ITimer? _timer;
    private bool _disposed;

    public ValueTask<bool> WaitAsync(ValueTask<bool> publish, TimeSpan timeout)
    {
        if (timeout > MaxTimeout)
        {
            // Keep the task timeout's response to a setting system timers cannot schedule.
            return new ValueTask<bool>(publish.AsTask().WaitAsync(timeout, clock));
        }

        if (publish.IsCompleted)
        {
            return publish;
        }

        var pending = new Pending(this, publish, timeout);
        lock (_gate)
        {
            if (_disposed)
            {
                pending.Finish(false, null);
            }
            else
            {
                pending.Started = clock.GetTimestamp();
                _waiting.AddLast(pending.Node);
                if (ReferenceEquals(_waiting.First, pending.Node))
                {
                    Arm();
                }
            }
        }

        pending.Watch();
        return new ValueTask<bool>(pending.Result);
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
            _timer?.Dispose();
            _timer = null;
            while (_waiting.First is { } first)
            {
                Remove(first.Value, false, null);
            }
        }
    }

    private void Arm()
    {
        if (_waiting.First is not { Value: var first })
        {
            _timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return;
        }

        var remaining = first.Timeout - clock.GetElapsedTime(first.Started);
        _timer ??= clock.CreateTimer(static state => ((PublishTimeouts)state!).Expire(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _timer.Change(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero, Timeout.InfiniteTimeSpan);
    }

    private void Expire()
    {
        lock (_gate)
        {
            List<Pending>? expired = null;
            while (_waiting.First is { Value: var pending } && clock.GetElapsedTime(pending.Started) >= pending.Timeout)
            {
                _waiting.Remove(pending.Node);
                (expired ??= []).Add(pending);
            }

            Arm();
            if (expired is not null)
            {
                foreach (var pending in expired)
                {
                    pending.Finish(false, null);
                }
            }
        }
    }

    private void Complete(Pending pending, bool result, Exception? fatal)
    {
        lock (_gate)
        {
            if (pending.Node.List is null)
            {
                return;
            }

            var wasFirst = ReferenceEquals(_waiting.First, pending.Node);
            _waiting.Remove(pending.Node);
            if (wasFirst)
            {
                Arm();
            }

            pending.Finish(result, fatal);
        }
    }

    private void Remove(Pending pending, bool result, Exception? fatal)
    {
        _waiting.Remove(pending.Node);
        pending.Finish(result, fatal);
    }

    private sealed class Pending
    {
        private readonly TaskCompletionSource<bool> _result = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private PublishTimeouts? _owner;
        private ConfiguredValueTaskAwaitable<bool>.ConfiguredValueTaskAwaiter _publish;

        public Pending(PublishTimeouts owner, ValueTask<bool> publish, TimeSpan timeout)
        {
            _owner = owner;
            _publish = publish.ConfigureAwait(false).GetAwaiter();
            Timeout = timeout;
            Node = new LinkedListNode<Pending>(this);
        }

        public long Started { get; set; }

        public TimeSpan Timeout { get; }

        public LinkedListNode<Pending> Node { get; }

        public Task<bool> Result => _result.Task;

        public void Watch()
        {
            if (_publish.IsCompleted)
            {
                Observe();
            }
            else
            {
                _publish.UnsafeOnCompleted(Observe);
            }
        }

        public void Finish(bool result, Exception? fatal)
        {
            // The broker can still complete after a timeout. Its continuation no longer needs the router.
            Volatile.Write(ref _owner, null);
            if (fatal is null)
            {
                _result.SetResult(result);
            }
            else
            {
                _result.SetException(fatal);
            }
        }

        private void Observe()
        {
            var result = false;
            OutOfMemoryException? fatal = null;
            try
            {
                result = _publish.GetResult();
            }
            catch (OutOfMemoryException ex)
            {
                fatal = ex;
            }
            catch (Exception)
            {
                // Publication failed, and the caller will retry.
            }

            _publish = default;
            Volatile.Read(ref _owner)?.Complete(this, result, fatal);
        }
    }
}
