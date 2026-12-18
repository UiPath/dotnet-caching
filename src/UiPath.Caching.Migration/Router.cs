using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed class Router : IRouter, IAsyncDisposable
{
    private static readonly TimeSpan PhaseLimit = TimeSpan.FromSeconds(5);

    private readonly Dictionary<string, (Type Type, object Cache)> _caches = [with(StringComparer.Ordinal)];
    private readonly IReadOnlyDictionary<string, string> _excluded;
    private readonly Lock _stopGate = new();
    private long _stopBegan;
    private TaskCompletionSource? _stop;
    private TaskCompletionSource? _cleaned;

    public Router(RouterCore core, IEnumerable<Func<RouterCore, (string Name, Type Type, object Cache)>> registrations, IReadOnlyDictionary<string, string>? excluded = null)
        : this(core, registrations.Select(create => create(core)), excluded)
    {
    }

    public Router(RouterCore core, IEnumerable<(string Name, Type Type, object Cache)> caches, IReadOnlyDictionary<string, string>? excluded = null)
    {
        Core = core;
        _excluded = excluded ?? new Dictionary<string, string>();
        foreach (var (name, type, cache) in caches)
        {
            _caches.Add(name, (type, cache));
        }
    }

    public event Action<RouterMode, RouterModeReason>? ModeChanged
    {
        add => Core.ModeChanged += value;
        remove => Core.ModeChanged -= value;
    }

    public RouterMode Mode => Core.Mode;

    public RouterModeReason ModeReason => Core.ModeReason;

    internal RouterAdvertiser? Advertiser { get; init; }

    /// <summary>The router's shared state, which a test reaches to set the parts that the build wires.</summary>
    internal RouterCore Core { get; }

    internal ISerializerProxy<byte[]>? Envelope { get; init; }

    internal TimeProvider Clock => Core.Clock;

    internal KeyMoveNode? KeyMove { get; init; }

    /// <summary>The listening of each instance move group, which the node's acknowledgements move; null without an instance move.</summary>
    internal IReadOnlyDictionary<string, InstanceListening>? InstanceListening { get; init; }

    /// <summary>The stream hold of the instance move groups; null without an instance move.</summary>
    internal InstanceStreams? InstanceStreams { get; init; }

    /// <summary>The facts of the instance move's gates that the host hands its node; null without an instance move or adverts.</summary>
    internal InstanceHostGates? InstanceGates { get; init; }

    /// <summary>The router's own connector, which an instance move's destination replaces; null for the application's connector.</summary>
    internal IRedisConnector? Connector { get; init; }

    internal LibraryParts? Library => Core.StartedParts;

    public async Task ClearAsync(string cacheName, CancellationToken cancellationToken = default)
    {
        Core.ThrowIfStopped();
        if (!_caches.TryGetValue(cacheName, out var entry))
        {
            throw new KeyNotFoundException($"No cache named '{cacheName}' is registered with the router.");
        }

        await ((IRouterParticipant)entry.Cache).ClearAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task EnterBypassAsync(CancellationToken cancellationToken = default)
    {
        Core.ThrowIfStopped();
        return Core.EnterBypassAsync(cancellationToken);
    }

    public Task LeaveBypassAsync(CancellationToken cancellationToken = default)
    {
        Core.ThrowIfStopped();
        return Core.LeaveBypassAsync(cancellationToken);
    }


    public ICache<T> Get<T>(string cacheName)
        where T : class
    {
        if (_excluded.TryGetValue(cacheName, out var reason))
        {
            throw new InvalidOperationException($"Cache '{cacheName}' is excluded from the router and stays on the application's own client: {reason}");
        }

        if (!_caches.TryGetValue(cacheName, out var entry))
        {
            throw new KeyNotFoundException($"No cache named '{cacheName}' is registered with the router.");
        }

        return entry.Cache as ICache<T>
            ?? throw new InvalidOperationException(IsHash(entry.Type) ? $"Cache '{cacheName}' is a hash cache: use GetHash." : $"Cache '{cacheName}' holds {entry.Type.Name}, not {typeof(T).Name}.");
    }

    public IHashCache<T> GetHash<T>(string cacheName)
        where T : class
    {
        if (!_caches.TryGetValue(cacheName, out var entry))
        {
            throw new KeyNotFoundException($"No cache named '{cacheName}' is registered with the router.");
        }

        return entry.Cache as IHashCache<T>
            ?? throw new InvalidOperationException(IsHash(entry.Type) ? $"Cache '{cacheName}' holds hashes of {entry.Type.GenericTypeArguments[0].Name}, not {typeof(T).Name}." : $"Cache '{cacheName}' is not a hash cache: use Get.");
    }

    public ISetCache GetSet(string cacheName)
    {
        Core.ThrowIfStopped();
        if (!_caches.TryGetValue(cacheName, out var entry))
        {
            throw new KeyNotFoundException($"No cache named '{cacheName}' is registered with the router.");
        }

        return entry.Cache as ISetCache ?? throw new InvalidOperationException($"Cache '{cacheName}' is not a set cache.");
    }

    /// <summary>Refuses new calls and cleans up once, whoever asks and whatever they cancel. The wait is bounded; a call or a pending key that outlives the bound keeps the router's resources alive until it has ended.</summary>
    public Task StopAsync(CancellationToken cancellationToken)
    {
        TaskCompletionSource stopped;
        var first = false;
        lock (_stopGate)
        {
            if (_stop is null)
            {
                _stop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _cleaned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                first = true;
            }

            stopped = _stop;
        }

        if (first)
        {
            _ = CleanupAsync(stopped, _cleaned!);
        }

        return stopped.Task.WaitAsync(cancellationToken);
    }

    /// <summary>Waits for in-flight writes and retries before releasing router resources.</summary>
    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        await _cleaned!.Task.ConfigureAwait(false);
    }

    /// <summary>Runs the dry run of a key move group (<c>fwd</c> or <c>rev</c>) and stores its report.</summary>
    internal async Task<DryRunReport> DryRunAsync(string group, string direction = "fwd", CancellationToken cancellationToken = default)
    {
        var parts = Core.StartedParts;
        if (parts?.InstanceMoves?.Invoke(group) is not null)
        {
            throw new InvalidOperationException($"Group '{group}' is in an instance move: its leader runs the dry run over the source before the start, with no on-demand run.");
        }

        var service = parts?.DryRuns ?? throw new InvalidOperationException("The library is not started or no key move group is set.");
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, Core.StopToken);
        return await service.RunAsync(group, direction, linked.Token).ConfigureAwait(false);
    }

    /// <summary>Completes once a library start has succeeded, or at once when one has; ends with <see cref="OperationCanceledException"/> when the token is cancelled or the router begins to stop before a start (a stop's carries a cancelled token that is not the caller's, so a filter on the caller's own token does not match it), and with <see cref="InvalidOperationException"/> holding the last failure when starts have kept failing for the start wait bound.</summary>
    internal async Task WaitUntilStartedAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            try
            {
                await Core.LibraryStartedOnce.WaitAsync(RouterCore.StartWaitBound, Core.Clock, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException) when (Core.LastStartFailure is { } failure)
            {
                throw new InvalidOperationException($"The library has not started after {RouterCore.StartWaitBound.TotalSeconds:0} seconds and the last start attempt failed; the start is still retried. The last failure is the inner exception.", failure);
            }
            catch (TimeoutException)
            {
                // No attempt failed: the start is still running, or a bypass flag keeps it off; both are waits, not faults, and are logged so they are not silent.
                Core.NoteStartPending();
            }
        }
    }

    internal RoutedCache<T>? Find<T>(string cacheName)
        where T : class =>
        _caches.TryGetValue(cacheName, out var entry) ? entry.Cache as RoutedCache<T> : null;

    internal RoutedHashCache<T>? FindHash<T>(string cacheName)
        where T : class =>
        _caches.TryGetValue(cacheName, out var entry) ? entry.Cache as RoutedHashCache<T> : null;

    internal void Start()
    {
        // The settings are read, then the switch state, before the first call is admitted.
        var spent = Core.StartPollers();
        Core.Cutovers?.Initialize(Core.StartBound, Core.Clock);
        Core.Start(spent);
        AttachBridge();
        if (Advertiser is { } advertiser)
        {
            Core.ModeChanged += (_, _) => advertiser.Nudge();
            if (Core.Cutovers is { } changing)
            {
                changing.Changed += advertiser.Nudge;
            }

            advertiser.Start();
        }

        if (Core.Cutovers is { } cutovers)
        {
            Core.ModeChanged += (_, _) => cutovers.RequestRefresh();
            cutovers.Start();
        }
    }

    /// <summary>Delivers the older client's messages to this router's caches; needs no started library.</summary>
    internal void AttachBridge() =>
        Core.Bridge?.Attach(
            name => _caches.TryGetValue(name, out var entry) ? entry.Cache as IRouterParticipant : null,
            () =>
            {
                foreach (var (_, cache) in _caches.Values)
                {
                    (cache as IRouterParticipant)?.ResetLocal();
                }
            });

    private static bool IsHash(Type type) => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IHashCache<>);

    private static void WarnInFlight(IRouterParticipant[] stoppables)
    {
        foreach (var stoppable in stoppables)
        {
            stoppable.WarnRetriesInFlight();
        }
    }

    private static Task StopRetries(IRouterParticipant[] stoppables) => Task.WhenAll(stoppables.Select(stoppable => stoppable.StopRetriesAsync()));

    private static Task PendingSettled(IRouterParticipant[] stoppables) => Task.WhenAll(stoppables.Select(stoppable => stoppable.WhenPendingSettledAsync()));

    private async Task CleanupAsync(TaskCompletionSource foreground, TaskCompletionSource cleaned)
    {
        try
        {
            await StepsAsync(foreground).ConfigureAwait(false);
            foreground.TrySetResult();
            cleaned.TrySetResult();
        }
        catch (Exception ex)
        {
            foreground.TrySetException(ex);
            cleaned.TrySetException(ex);
        }
        finally
        {
            // A stop that failed part way still takes the advertisement down; StopAsync never throws and runs once.
            if (Advertiser is { Stopped: false } advertiser)
            {
                await advertiser.StopAsync(PhaseLimit).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Completes <paramref name="foreground"/> once the stop's bounded part has run; whatever overran its bound carries on after that, in order, before anything is disposed.</summary>
    private async Task StepsAsync(TaskCompletionSource foreground)
    {
        Core.BeginStop();
        _stopBegan = Core.Clock.GetTimestamp();
        var stoppables = _caches.Values.Select(entry => entry.Cache).OfType<IRouterParticipant>().ToArray();

        await DrainOperationsAsync(stoppables, foreground).ConfigureAwait(false);
        await FinishStopAsync(stoppables, foreground).ConfigureAwait(false);
    }

    private async Task DrainOperationsAsync(IRouterParticipant[] stoppables, TaskCompletionSource foreground)
    {
        // Calls that were admitted finish first; a pending key stays protected until its own command can no longer land.
        var drained = await WithinAsync(Core.OperationsDrained).ConfigureAwait(false);
        var retries = drained ? StopRetries(stoppables) : Task.CompletedTask;

        var settled = await WithinAsync(PendingSettled(stoppables)).ConfigureAwait(false);
        if (!drained || !settled)
        {
            WarnInFlight(stoppables);
            // A later key-level invalidation covers any write still in flight.
            var invalidate = Task.WhenAll(stoppables.Select(stoppable => stoppable.InvalidateAsync()));
            await WithinAsync(invalidate).ConfigureAwait(false);
            foreground.TrySetResult();
            await invalidate.ConfigureAwait(false);

            await Core.OperationsDrained.ConfigureAwait(false);
            retries = StopRetries(stoppables);
            await Core.SettlePendingAsync(stoppables).ConfigureAwait(false);
        }

        // Foreground stop may time out while a retry still uses the router's resources.
        if (!await WithinAsync(retries).ConfigureAwait(false))
        {
            WarnInFlight(stoppables);
            foreground.TrySetResult();
        }

        await retries.ConfigureAwait(false);
    }

    private async Task FinishStopAsync(IRouterParticipant[] stoppables, TaskCompletionSource foreground)
    {
        var flush = Task.WhenAll(stoppables.Select(stoppable => stoppable.FlushAsync()));
        await CompleteStopPhaseAsync(flush, foreground).ConfigureAwait(false);
        Core.CancelBackground();
        await Core.StopPollersAsync().ConfigureAwait(false);

        // Started on the pool, so the phase bound runs even if the drain does not yield. The token is None on purpose: the drain runs to the end.
        var background = Task.Run(Core.DrainAsync, CancellationToken.None);
        await CompleteStopPhaseAsync(background, foreground).ConfigureAwait(false);
        Core.Bridge?.Detach();
        if (Advertiser is { } advertiser)
        {
            // Departs only after every call has ended, so a reader never sees this node gone while it still serves.
            var departed = advertiser.StopAsync(PhaseLimit);
            await CompleteStopPhaseAsync(departed, foreground).ConfigureAwait(false);
        }

        // A transition that an outside caller started holds the lock until it ends; the semaphore is disposed only after every one has.
        await BoundedStop.CompletesAsync(Core.TransitionsEnded, Core.CleanupBound, Core.Clock).ConfigureAwait(false);
        foreach (var (_, cache) in _caches.Values)
        {
            (cache as IDisposable)?.Dispose();
        }

        var release = Core.ReleaseLibraryAsync();
        await CompleteStopPhaseAsync(release, foreground).ConfigureAwait(false);
        Core.DisposeResources();
    }

    private async Task CompleteStopPhaseAsync(Task phase, TaskCompletionSource foreground)
    {
        if (!await WithinAsync(phase).ConfigureAwait(false))
        {
            foreground.TrySetResult();
        }

        await phase.ConfigureAwait(false);
    }

    // Shutdown phases share the same foreground deadline.
    private async Task<bool> WithinAsync(Task task)
    {
        var left = PhaseLimit - Core.Clock.GetElapsedTime(Volatile.Read(ref _stopBegan));
        if (left <= TimeSpan.Zero)
        {
            return task.IsCompleted;
        }

        try
        {
            await task.WaitAsync(left, Core.Clock, CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }
    }
}
