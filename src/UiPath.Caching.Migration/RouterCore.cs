using System.Collections.Concurrent;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the caches of one node share: the clock, the local tier, the path predicate and the background work.</summary>
internal sealed partial class RouterCore(TimeProvider clock, PolledGroups<bool> useLibrary, ILogger logger)
{
    private static readonly TimeSpan LogInterval = TimeSpan.FromSeconds(30);

    private readonly ConcurrentDictionary<Task, byte> _background = new();
    private readonly CancellationTokenSource _stopping = new();
    private readonly TaskCompletionSource _operationsDrained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _lastLoggedAt = long.MinValue;
    private long _lastVersionLoggedAt = long.MinValue;
    private long _lastUndoLoggedAt = long.MinValue;
    private long _lastFaultLoggedAt = long.MinValue;
    private int _stopped;
    private int _active;

    public TimeProvider Clock { get; } = clock;

    /// <summary>Set before caches are created so they share the key move node's version stamps.</summary>
    public VersionRegistry? KeyMoveVersions { get; set; }

    public Func<CancellationToken, ValueTask<IDatabase>>? SourceDatabase { get; init; }

    public LocalTier Tier { get; } = new(clock);

    public PublishTimeouts Publications { get; } = new(clock);

    public PolledGroups<bool> LibrarySetting { get; } = useLibrary;

    /// <summary>The older client's channel, when the application has one; set before the router starts.</summary>
    public BridgeHost? Bridge { get; set; }

    public bool IsIdle => _background.IsEmpty;

    public int BackgroundCount => _background.Count;

    public bool IsStopped => Volatile.Read(ref _stopped) != 0;

    /// <summary>Completes once the router is stopped and every admitted operation has ended.</summary>
    public Task OperationsDrained => _operationsDrained.Task;

    public void ThrowIfStopped() => ObjectDisposedException.ThrowIf(IsStopped, typeof(IRouter));

    public void RequireSourceForUnstampedClear(GroupCutover? cutover, Route route, string cacheId)
    {
        var current = Revalidate(cutover, route);
        if (current.Path == RoutePath.Library && (current.NoFallback || !MaySourceFallback(cutover)))
        {
            throw new CacheUnavailableException($"The library cannot answer after cutover for cache '{cacheId}'.");
        }
    }

    public async ValueTask<WriteResult> DeleteSourceVersionAsync(GroupCutover? cutover, VersionedRedisKeys? keys, string version, string key, string[]? fields, CancellationToken cancellationToken)
    {
        if (SourceDatabase is not { } connect || keys is null || cutover?.TryBeginSource() == false)
        {
            return WriteOutcome.NotSent;
        }

        try
        {
            if (!MaySourceFallback(cutover))
            {
                return WriteOutcome.NotSent;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var database = await connect(cancellationToken).ConfigureAwait(false);
            var redisKey = keys.KeyOf(key, version);
            cancellationToken.ThrowIfCancellationRequested();
            return MaySourceFallback(cutover)
                ? await DeleteSourceKeyAsync(database, redisKey, fields, cancellationToken).ConfigureAwait(false)
                : WriteOutcome.NotSent;
        }
        finally
        {
            cutover?.EndSource();
        }
    }

    public void Run(Func<CancellationToken, Task> work)
    {
        if (_stopping.IsCancellationRequested)
        {
            return;
        }

        var task = Task.Run(() => work(_stopping.Token), CancellationToken.None);
        _background.TryAdd(task, 0);
        _ = task.ContinueWith(
            done =>
            {
                _background.TryRemove(done, out _);
                return done.Exception;
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    public void BeginStop()
    {
        Interlocked.Exchange(ref _stopped, 1);

        // Ends every wait for a start that has not come, whatever a later stop step does; a start that came first stays complete.
        // The token is already cancelled, so a caller sees the cancellation as its own, and the stop source, which a dispose may have released, is not read.
        _libraryStartedOnce.TrySetCanceled(new CancellationToken(canceled: true));
        if (Volatile.Read(ref _transitions) == 0)
        {
            _transitionsEnded.TrySetResult();
        }

        if (Volatile.Read(ref _active) == 0)
        {
            _operationsDrained.TrySetResult();
        }
    }

    public void CancelBackground()
    {
        try
        {
            _stopping.Cancel();
        }
        finally
        {
            Publications.Dispose();
        }
    }

    /// <summary>Ends the pollers after <see cref="CancelBackground"/>; a read that ignores its token is left running past <see cref="CleanupBound"/>.</summary>
    public Task StopPollersAsync() => BoundedStop.CompletesAsync(Task.WhenAll(AllPolled().Select(source => source.DisposeAsync().AsTask())), CleanupBound, Clock);

    /// <summary>Completes when the background work has ended; a task that fails or is stopped counts as ended.</summary>
    public async Task DrainAsync()
    {
        while (true)
        {
            var running = new List<Task>();
            foreach (var task in _background.Keys)
            {
                if (task.IsCompleted)
                {
                    _ = task.Exception;
                    _background.TryRemove(task, out _);
                }
                else
                {
                    running.Add(task);
                }
            }

            if (running.Count == 0)
            {
                return;
            }

            await Task.WhenAll(running.Select(Ended)).ConfigureAwait(false);
        }
    }

    public void LogPublishFailed(string cache)
    {
        if (Due(ref _lastLoggedAt))
        {
            PublishFailedLog(cache);
        }
    }

    /// <summary>Throttled like the publish failures, on a clock of its own.</summary>
    public void LogFillKept(string cache)
    {
        if (Due(ref _lastUndoLoggedAt))
        {
            FillKeptLog(cache);
        }
    }

    /// <summary>Throttled like the publish failures, on a clock of its own.</summary>
    public void LogVersionDeleteFailed(string cache, string version)
    {
        if (Due(ref _lastVersionLoggedAt))
        {
            VersionDeleteFailedLog(cache, version);
        }
    }

    /// <summary>Throttled like the publish failures, on a clock of its own.</summary>
    public void LogClientFault(string cache, Exception exception)
    {
        if (Due(ref _lastFaultLoggedAt))
        {
            ClientFaultLog(exception, cache);
        }
    }

    public void LogNoVersionSet(string cache) => NoVersionSetLog(cache);

    public void LogRetriesInFlight(string cache, string keys) => RetriesInFlightLog(cache, keys);

    /// <summary>Only after <see cref="DrainAsync()"/> has completed: no task is left to use them.</summary>
    public void DisposeResources()
    {
        _stopping.Dispose();
        if (Volatile.Read(ref _transitions) == 0)
        {
            _transition.Dispose();
        }

        Tier.Dispose();
    }

    private static async ValueTask<WriteResult> DeleteSourceKeyAsync(IDatabase database, RedisKey key, string[]? fields, CancellationToken cancellationToken)
    {
        if (fields is null)
        {
            await database.KeyDeleteAsync(key, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await database.HashDeleteAsync(key, Array.ConvertAll(fields, static field => (RedisValue)field), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        return WriteOutcome.Committed;
    }

    private static async Task Ended(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Whatever ended the task, it has ended.
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The stop of cache {Cache} went past its bound with a write still in flight for key(s) {Keys}; shutdown keeps waiting for it, and the key is announced once it has returned.")]
    private partial void RetriesInFlightLog(string cache, string keys);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Publishing an invalidation for cache {Cache} failed; peers may serve a local copy until its cap, and the publish is retried.")]
    private partial void PublishFailedLog(string cache);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A generated value of cache {Cache} was stored after another node removed its key, and taking it back was refused; the old value may be served until it expires.")]
    private partial void FillKeptLog(string cache);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A delete of cache {Cache} did not commit on its version {Version}; that version may serve the old value, and the delete is retried until the cache's entry life ends.")]
    private partial void VersionDeleteFailedLog(string cache, string version);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A store command of cache {Cache} failed with an error the router did not expect; the read was answered as a miss or the write as not confirmed.")]
    private partial void ClientFaultLog(Exception exception, string cache);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} is versioned but in no key move group, so the durable version set is unavailable: its deletes and clears reach its own and its previous version only.")]
    private partial void NoVersionSetLog(string cache);

    private bool Due(ref long lastAt)
    {
        var now = Clock.GetTimestamp();
        var last = Interlocked.Read(ref lastAt);
        if (last != long.MinValue && Clock.GetElapsedTime(last, now) < LogInterval)
        {
            return false;
        }

        return Interlocked.CompareExchange(ref lastAt, now, last) == last;
    }
}
