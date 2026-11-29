using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>Keeps at most one read out per endpoint, so a server that does not answer is not asked again until it does.</summary>
internal sealed class PendingReads
{
    private const int FirstSweepAt = 8;

    private static readonly Action<Task> ObserveFault = static task =>
    {
        var exception = task.Exception;
        Observed?.Invoke(task, exception);
    };

    private readonly object _gate = new();
    private readonly Dictionary<EndPoint, Task> _reads = [];
    private int _sweepAt = FirstSweepAt;

    /// <summary>Raised once a given-up read has faulted, with the exception that was taken from it.</summary>
    internal static event Action<Task, AggregateException?>? Observed;

    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _reads.Count;
            }
        }
    }

    /// <returns>The read it started, or null when the previous read of <paramref name="key"/> has not finished.</returns>
    public Task<T>? TryStart<T>(EndPoint key, Func<Task<T>> start) => Begin(key, start, join: false);

    /// <returns>The read of <paramref name="key"/> that is still out, so every caller gets its one result, or a new one.</returns>
    public Task<T> StartOrJoin<T>(EndPoint key, Func<Task<T>> start) => Begin(key, start, join: true)!;

    // Once per read, when it starts: whatever a read that nobody waits for any longer throws is taken, so it never surfaces as an unobserved exception.
    private static void Observe(Task read) => read.ContinueWith(ObserveFault, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

    private Task<T>? Begin<T>(EndPoint key, Func<Task<T>> start, bool join)
    {
        lock (_gate)
        {
            if (_reads.TryGetValue(key, out var previous))
            {
                if (!previous.IsCompleted)
                {
                    return join ? (Task<T>)previous : null;
                }
            }
            else if (_reads.Count >= _sweepAt)
            {
                // Finished reads are dropped only once the map has doubled, so endpoint churn cannot grow it and a read that completes at once does not sweep it each round.
                foreach (var (endpoint, read) in _reads)
                {
                    if (read.IsCompleted)
                    {
                        _reads.Remove(endpoint);
                    }
                }

                _sweepAt = Math.Max(FirstSweepAt, _reads.Count * 2);
            }

            var started = start();
            if (!started.IsCompletedSuccessfully)
            {
                Observe(started);
            }

            _reads[key] = started;
            return started;
        }
    }
}