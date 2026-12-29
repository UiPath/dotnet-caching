using System.Collections.Concurrent;
using UiPath.Caching.FeatureFlags;

namespace UiPath.Caching.Migration;

internal sealed partial class RouterCore
{
    /// <summary>How long a wait for the first start lasts, while starts keep failing, before it reports the last failure.</summary>
    internal static readonly TimeSpan StartWaitBound = TimeSpan.FromSeconds(30);

    private const int LibraryIndex = 0;
    private const int BypassIndex = 1;

    private const string PendingFlagReason = "the bypass flag keeps the library off while no group has cut over";
    private const string PendingAttemptReason = "the start attempt has not returned";
    private const string PendingDelayReason = "no attempt is running while the next one waits for its retry delay";
    private static readonly TimeSpan SubscriptionPoll = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan FirstStartRetry = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxStartRetry = TimeSpan.FromMinutes(1);

    // One counter per cache line: every call touches the one of its mode, and the two must not share a line.
    private readonly PaddedCounter[] _calls = new PaddedCounter[2];
    private readonly TaskCompletionSource?[] _callsDrained = new TaskCompletionSource?[2];
    private readonly SemaphoreSlim _transition = new(1, 1);
    private readonly List<IRouterParticipant> _participants = [];
    private readonly ConcurrentQueue<(RouterMode Mode, RouterModeReason Reason)> _notifications = new();
    private readonly TaskCompletionSource _transitionsEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<IPolledSource> _polled = [];
    private readonly TaskCompletionSource _firstAttempt = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _libraryStartedOnce = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Func<CancellationToken, Task<LibraryParts>>? _libraryFactory;
    private Exception? _lastStartFailure;
    private string? _pendingReason;
    private int _attemptRunning;
    private LibraryParts? _started;
    private int _mode;
    private int _tierClosed;
    private int _flagSeen = -1;
    private int _flagStarted;
    private int _pollersStarted;
    private int _requested;
    private int _libraryDown;
    private int _startLoop;
    private int _retryScheduled;
    private TaskCompletionSource _startNudge = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Lazy<(TimeSpan Timeout, string Origin)> _sourceTimeout = new(() => (TimeSpan.FromSeconds(30), SourceClientTimeout.FromFallback));
    private int _dispatching;
    private int _transitions;
    private int _unfinishedCleanup;

    public event Action<RouterMode, RouterModeReason>? ModeChanged;

    /// <summary>Raised with the error of each library start that failed.</summary>
    internal event Action<Exception>? StartFailed;

    /// <summary>A live setting polled in the background, read from its cache on every call; true means every call takes the source path.</summary>
    public PolledFlag? BypassFlag { get; init; }

    /// <summary>The longest a source-path call runs; a deadline of this length bounds a transition's waits and drain, except the wait for pending writes (see <see cref="PendingDeadline"/>).</summary>
    public TimeSpan SourceTimeout
    {
        get => _sourceTimeout.Value.Timeout;
        init => _sourceTimeout = new(() => (value, SourceClientTimeout.FromBuilder));
    }

    /// <summary>Resolves the source timeout on first use, for a timeout that comes from the source client and must not call its factory while the router is built.</summary>
    public Func<(TimeSpan Timeout, string Origin)> SourceTimeoutResolver
    {
        get => () => _sourceTimeout.Value;
        init => _sourceTimeout = new(value);
    }

    /// <summary>How long a leave and a source clear wait for pending writes: the source timeout, or the longest pending window of a registration when that is longer, since a write of unknown outcome stays pending that long.</summary>
    public TimeSpan PendingDeadline => Snapshot().Aggregate(SourceTimeout, (longest, participant) => participant.RegisteredPendingWindow > longest ? participant.RegisteredPendingWindow : longest);

    /// <summary>How long router creation waits for the first library start before it runs on the source.</summary>
    public TimeSpan StartBound { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>How long a cleanup step that ignores its token is waited for before the router moves on.</summary>
    public TimeSpan CleanupBound { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Completes once the router is stopped and every admitted transition has ended.</summary>
    public Task TransitionsEnded => _transitionsEnded.Task;

    /// <summary>Cleanup steps that did not finish in their bound and were left running.</summary>
    public int UnfinishedCleanup => Volatile.Read(ref _unfinishedCleanup);

    public CancellationToken StopToken => _stopping.Token;

    public RouterMode Mode => Volatile.Read(ref _mode) == BypassIndex ? RouterMode.BypassLibrary : RouterMode.Library;

    public RouterModeReason ModeReason => Mode == RouterMode.Library ? RouterModeReason.Default : CurrentReason();

    public bool LibraryStarted => Volatile.Read(ref _libraryDown) == 0;

    /// <summary>Completes the first time a library start succeeds, and stays complete.</summary>
    internal Task LibraryStartedOnce => _libraryFactory is null ? Task.CompletedTask : _libraryStartedOnce.Task;

    /// <summary>The error of the last library start that failed; null before any did, once one succeeded, and while the bypass flag keeps the library off, since no start is tried then. A host that waits for the library reads it, since the retry waits on the router's clock.</summary>
    internal Exception? LastStartFailure => FlagKeepsLibraryOff ? null : Volatile.Read(ref _lastStartFailure);

    /// <summary>The parts of the library start in force; null while none is.</summary>
    internal LibraryParts? StartedParts => Volatile.Read(ref _started);

    private bool WantBypass => Volatile.Read(ref _requested) == 1 || Volatile.Read(ref _flagSeen) == 1 || !LibraryStarted;

    /// <summary>The bypass flag asks for no library at all, unless a group has cut over: that group is answered by the library alone, so the library runs for it with the flag on.</summary>
    private bool FlagKeepsLibraryOff => Volatile.Read(ref _flagSeen) == 1 && !AnyCutoverApplied;

    /// <summary>Admits one operation and decides its path. After the stop the call is held: no client answers it and it counts nowhere.</summary>
    public Admission Admit(string group, out Route route)
    {
        if (!TryAdmit(out var admission))
        {
            route = RoutePrecedence.Stopped;
            return default;
        }

        route = RoutePrecedence.Resolve(admission.Mode == BypassIndex || !LibraryStarted, !LibraryStarted, ReadFlag(), Volatile.Read(ref _tierClosed) == 0, LibrarySetting, group);
        return admission;
    }

    /// <summary>Admits an operation that has no path of its own, such as a clear, or throws before anything is sent when the router is stopped.</summary>
    public Admission Admit() => TryAdmit(out var admission) ? admission : throw new ObjectDisposedException(nameof(IRouter));

    public void Exit(int mode)
    {
        LeaveMode(mode);
        ExitActive();
    }

    public void Register(IRouterParticipant participant)
    {
        lock (_participants)
        {
            _participants.Add(participant);
        }
    }

    /// <summary>Whether every cache of <paramref name="group"/> that takes invalidations on the destination of an instance move reads there now.</summary>
    public bool ReceivesOnDestination(string group) =>
        Snapshot().OfType<IInstanceReceiver>().Where(receiver => receiver.Group == group).All(receiver => receiver.ReceivesOnDestination);

    /// <summary>Makes the library a stack that can fail to start; until <see cref="Start()"/> succeeds the router is in bypass.</summary>
    public void UseLibrary(Func<CancellationToken, Task<LibraryParts>> factory)
    {
        _libraryFactory = factory;
        Volatile.Write(ref _libraryDown, 1);
    }

    /// <summary>Adds a setting the router starts, waits for at its start and stops; add it before <see cref="StartPollers"/>.</summary>
    public void AddPolled(IPolledSource source) => _polled.Add(source);

    /// <summary>Starts every poller, waits at most <see cref="StartBound"/> for the first read of each and returns the time the wait took; a second call does nothing. A setting that has not landed by then reads as failed until it does.</summary>
    public TimeSpan StartPollers()
    {
        if (Interlocked.Exchange(ref _pollersStarted, 1) == 1)
        {
            return TimeSpan.Zero;
        }

        var begun = Clock.GetTimestamp();

        var sources = AllPolled().ToArray();
        foreach (var source in sources)
        {
            source.Start(_stopping.Token);
        }

        BoundedStop.CompletesAsync(Task.WhenAll(sources.Select(source => source.FirstRefresh)), StartBound, Clock).GetAwaiter().GetResult();
        return Clock.GetElapsedTime(begun);
    }

    /// <summary>Starts the pollers, the flag and the library in the background and waits at most <see cref="StartBound"/> for the first read of each setting and the library; without it, or with the bypass flag on or unread, the router starts in bypass.</summary>
    public void Start() => Start(StartPollers());

    /// <summary>Starts the flag and the library with what is left of <see cref="StartBound"/> after the settings took <paramref name="spent"/>.</summary>
    public void Start(TimeSpan spent)
    {
        var first = Interlocked.Exchange(ref _flagStarted, 1) == 0;
        var flag = StartFlag();
        StartLibrary(flag, spent);
        if (first && BypassFlag is { } polled)
        {
            polled.Changed += OnFlagChanged;
            ApplyFlag(notify: true);
        }
    }

    public async Task EnterBypassAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _requested, 1);
        await ReconcileAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task LeaveBypassAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _requested, 0);
        try
        {
            if (!await ReconcileAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new TimeoutException("The router stayed in bypass: the library subscriptions or pending writes did not settle within the source timeout. It keeps trying in the background.");
            }
        }
        catch (OperationCanceledException)
        {
            Volatile.Write(ref _requested, 1);
            throw;
        }
    }

    /// <summary>Stops what the library started and removes this node's topics and consumer groups; each step is bounded and none throws.</summary>
    public async Task ReleaseLibraryAsync()
    {
        var parts = Interlocked.Exchange(ref _started, null);
        if (parts is null)
        {
            return;
        }

        await StopHostedAsync(parts).ConfigureAwait(false);

        // The node is stopped, so no acknowledgement can move a hold after this; the holds no read has released stay.
        parts.DisarmHolds?.Invoke();

        // Caches of one value type share the direct topic, which is released once.
        var released = new HashSet<TopicKey>();
        foreach (var participant in Snapshot())
        {
            foreach (var topic in new[] { participant.Topic, participant.DirectTopic }.OfType<TopicKey>().Where(released.Add))
            {
                using var bound = new CancellationTokenSource(CleanupBound, Clock);
                try
                {
                    try
                    {
                        await BoundedAsync(parts.ReleaseTopicAsync(topic, bound.Token), "topic release").ConfigureAwait(false);
                    }
                    finally
                    {
                        // A step that outlasted its bound is cut off here, not left running after the release has moved on.
                        await bound.CancelAsync().ConfigureAwait(false);
                    }
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    LogReleaseFailed(ex);
                }
            }
        }
    }

    /// <summary>The source timeout and where it came from, or a note that the source client's is not read yet, so the startup line does not force it.</summary>
    public string DescribeSourceTimeout() =>
        _sourceTimeout.IsValueCreated ? $"{_sourceTimeout.Value.Timeout} ({_sourceTimeout.Value.Origin})" : "read from the source client on first use, at most 30 seconds";

    /// <summary>Waits for every pending window to its real deadline; past <see cref="CleanupBound"/> one warning lists the keys still pending, and the wait goes on.</summary>
    public async Task SettlePendingAsync(IRouterParticipant[] participants)
    {
        var settled = Task.WhenAll(participants.Select(p => p.WhenPendingSettledAsync()));
        if (!await BoundedStop.CompletesAsync(settled, CleanupBound, Clock).ConfigureAwait(false))
        {
            var pending = participants.SelectMany(p => p.PendingKeys()).Select(p => $"{p.Cache}/{p.Key} until {p.Until:O}");
            LogPendingWait(string.Join(", ", pending));
        }

        await settled.ConfigureAwait(false);
    }

    /// <summary>Says that a start or a host has waited its bound for a library whose starts have not failed, so a start that hangs, or one the bypass flag keeps off, is not silent.</summary>
    internal void NoteStartPending(string? reason = null)
    {
        reason ??= PendingReason();

        // One line per reason, however many hosts wait and however many bounds pass.
        if (!ReferenceEquals(Interlocked.Exchange(ref _pendingReason, reason), reason))
        {
            LogLibraryStartPending(reason);
        }
    }

    private static TimeSpan NextStartRetry(TimeSpan delay) => delay * 2 > MaxStartRetry ? MaxStartRetry : delay * 2;

    private string PendingReason()
    {
        if (FlagKeepsLibraryOff)
        {
            return PendingFlagReason;
        }

        return Volatile.Read(ref _attemptRunning) == 1 ? PendingAttemptReason : PendingDelayReason;
    }

    private FlagState StartFlag()
    {
        if (BypassFlag is null)
        {
            return FlagState.Off;
        }

        ApplyFlag(notify: false);
        return ReadFlag();
    }

    private void StartLibrary(FlagState flag, TimeSpan spent)
    {
        if (_libraryFactory is null)
        {
            if (flag != FlagState.Off)
            {
                BeginBypass();
            }

            return;
        }

        if (flag != FlagState.Off)
        {
            BeginBypass();

            // No group has cut over: the flag asks for no library, so the first attempt waits for its delay.
            if (!AnyCutoverApplied)
            {
                EnsureLibraryStarting(immediate: false);
                return;
            }
        }

        // A group that has cut over is answered by the library alone, with the flag on or off, so its first calls wait for the start.
        EnsureLibraryStarting(immediate: true);
        var remaining = StartBound - spent;
        BoundedStop.CompletesAsync(_firstAttempt.Task, remaining < TimeSpan.Zero ? TimeSpan.Zero : remaining, Clock).GetAwaiter().GetResult();

        if (flag == FlagState.Off && !LibraryStarted)
        {
            BeginBypass();
            Run(ReconcileInBackground);

            // A failed attempt was reported as it failed. Without one the attempt has not returned, even when its task has not run yet.
            if (LastStartFailure is null)
            {
                NoteStartPending(PendingAttemptReason);
            }
        }
    }

    private bool TryAdmit(out Admission admission)
    {
        Interlocked.Increment(ref _active);
        if (IsStopped)
        {
            ExitActive();
            admission = default;
            return false;
        }

        // A call counts in the mode it started in; one that sees the mode change under it counts again, so a drain never misses it.
        int mode;
        while (true)
        {
            mode = Volatile.Read(ref _mode);
            Interlocked.Increment(ref _calls[mode].Value);
            if (Volatile.Read(ref _mode) == mode)
            {
                break;
            }

            LeaveMode(mode);
        }

        admission = new Admission(this, mode);
        return true;
    }

    private void ExitActive()
    {
        if (Interlocked.Decrement(ref _active) == 0 && IsStopped)
        {
            _operationsDrained.TrySetResult();
        }
    }

    private void LeaveMode(int mode)
    {
        if (Interlocked.Decrement(ref _calls[mode].Value) == 0 && Volatile.Read(ref _callsDrained[mode]) is { } drained)
        {
            drained.TrySetResult();
        }
    }

    private IEnumerable<IPolledSource> AllPolled()
    {
        yield return LibrarySetting;
        if (BypassFlag is { } flag)
        {
            yield return flag;
        }

        foreach (var source in _polled)
        {
            yield return source;
        }
    }

    private FlagState ReadFlag()
    {
        if (BypassFlag is not { } polled)
        {
            return FlagState.Off;
        }

        if (!polled.Read)
        {
            return FlagState.Failed;
        }

        return polled.Value ? FlagState.On : FlagState.Off;
    }

    private void OnFlagChanged() => ApplyFlag(notify: true);

    private void ApplyFlag(bool notify)
    {
        if (BypassFlag is not { Read: true } polled)
        {
            return;
        }

        // The Start path and a Changed callback may overlap: read again after the exchange, so the last value read is the one kept.
        int value;
        var changed = false;
        do
        {
            value = polled.Value ? 1 : 0;
            changed |= Interlocked.Exchange(ref _flagSeen, value) != value;
        }
        while ((polled.Value ? 1 : 0) != value);

        if (value == 1 && !AnyCutoverApplied)
        {
            // No start is tried while the flag is on and no group has cut over, so a failure from before it is not what a host that waits is told, even when it turns off again before the next attempt.
            Volatile.Write(ref _lastStartFailure, null);
        }

        if (changed)
        {
            Volatile.Write(ref _pendingReason, null);
        }

        if (changed && notify)
        {
            Run(ReconcileInBackground);
        }
    }

    private RouterModeReason CurrentReason()
    {
        if (Volatile.Read(ref _flagSeen) == 1)
        {
            return RouterModeReason.Flag;
        }

        return Volatile.Read(ref _requested) == 1 ? RouterModeReason.Requested : RouterModeReason.LibraryUnavailable;
    }

    private void BeginBypass()
    {
        Volatile.Write(ref _tierClosed, 1);
        Volatile.Write(ref _mode, BypassIndex);
        LogMode(RouterMode.BypassLibrary, CurrentReason());
    }

    private Task ReconcileInBackground(CancellationToken cancellationToken) => ReconcileAsync(cancellationToken, deliver: false);

    /// <summary>Moves the router to the mode its settings ask for, one transition at a time; false when it could not get there.</summary>
    private async Task<bool> ReconcileAsync(CancellationToken cancellationToken, bool deliver = true)
    {
        // Counted from here to the end of the transition, so a stop waits for it before it disposes the lock it holds.
        Interlocked.Increment(ref _transitions);
        try
        {
            ObjectDisposedException.ThrowIf(IsStopped, typeof(IRouter));
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stopping.Token);
            await _transition.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                while (WantBypass != (Volatile.Read(ref _mode) == BypassIndex))
                {
                    if (WantBypass)
                    {
                        await EnterAsync().ConfigureAwait(false);
                    }
                    else if (!await LeaveAsync(linked.Token).ConfigureAwait(false))
                    {
                        break;
                    }
                }
            }
            finally
            {
                _transition.Release();
            }
        }
        finally
        {
            if (Interlocked.Decrement(ref _transitions) == 0 && IsStopped)
            {
                _transitionsEnded.TrySetResult();
            }
        }

        // Handlers run with no lock held and outside the transition, so one may call back into the router.
        var delivery = DispatchNotifications();
        if (deliver)
        {
            await delivery.ConfigureAwait(false);
        }

        EnsureLibraryStarting();
        return WantBypass == (Volatile.Read(ref _mode) == BypassIndex);
    }
    /// <summary>Shared-tier hits stop and the tier is cleared before anything else; then calls started in library mode end.</summary>
    private async Task EnterAsync()
    {
        Volatile.Write(ref _tierClosed, 1);
        Volatile.Write(ref _mode, BypassIndex);
        ResetLocal();
        await DrainAsync(LibraryIndex, SourceTimeout, _stopping.Token).ConfigureAwait(false);
        var reason = CurrentReason();
        LogMode(RouterMode.BypassLibrary, reason);
        Enqueue(RouterMode.BypassLibrary, reason);
    }

    /// <summary>Waits for subscriptions and pending writes, then switches to library mode, drains bypass operations, and resets the local tier. Returns false if the initial wait exhausts the shared deadline.</summary>
    private async Task<bool> LeaveAsync(CancellationToken cancellationToken)
    {
        var begun = Clock.GetTimestamp();
        using var deadline = new CancellationTokenSource(SourceTimeout, Clock);
        using var pendingDeadline = new CancellationTokenSource(PendingDeadline, Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        using var pendingLinked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, pendingDeadline.Token);
        TimeSpan settleBegun;
        try
        {
            await WaitUntilAsync(() => Snapshot().All(participant => participant.IsSubscribed), linked.Token).ConfigureAwait(false);
            settleBegun = Clock.GetElapsedTime(begun);
            await Task.WhenAll(Snapshot().Select(participant => participant.WhenPendingSettledAsync())).WaitAsync(pendingLinked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when ((deadline.IsCancellationRequested || pendingDeadline.IsCancellationRequested) && !cancellationToken.IsCancellationRequested)
        {
            LogLeaveTimedOut();
            RouterTelemetry.CountLeaveTimedOut();
            ScheduleRetry();
            return false;
        }

        if (WantBypass)
        {
            return true;
        }

        // From here the transition is committed and ends whatever the caller does.
        Volatile.Write(ref _mode, LibraryIndex);
        var remaining = SourceTimeout - settleBegun;
        await DrainAsync(BypassIndex, remaining < TimeSpan.Zero ? TimeSpan.Zero : remaining, _stopping.Token).ConfigureAwait(false);
        ResetLocal();
        if (Volatile.Read(ref _mode) == LibraryIndex)
        {
            Volatile.Write(ref _tierClosed, 0);
        }

        LogMode(RouterMode.Library, RouterModeReason.Default);
        Enqueue(RouterMode.Library, RouterModeReason.Default);
        return true;
    }

    private void ScheduleRetry()
    {
        if (Interlocked.CompareExchange(ref _retryScheduled, 1, 0) == 0)
        {
            Run(async token =>
            {
                try
                {
                    await Task.Delay(SourceTimeout, Clock, token).ConfigureAwait(false);
                }
                finally
                {
                    Volatile.Write(ref _retryScheduled, 0);
                }

                await ReconcileAsync(token, deliver: false).ConfigureAwait(false);
            });
        }
    }

    private void ResetLocal()
    {
        Tier.Clear();
        foreach (var participant in Snapshot())
        {
            participant.ResetLocal();
        }
    }

    private IRouterParticipant[] Snapshot()
    {
        lock (_participants)
        {
            return [.. _participants];
        }
    }

    private async Task DrainAsync(int mode, TimeSpan bound, CancellationToken cancellationToken)
    {
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _callsDrained[mode], drained);
        if (Volatile.Read(ref _calls[mode].Value) == 0)
        {
            drained.TrySetResult();
        }

        try
        {
            await drained.Task.WaitAsync(bound, Clock, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // A call that outlives the bound is left behind; its marks are stale, so it cannot fill the tier.
            LogDrainTimedOut(mode == LibraryIndex ? "library" : "bypass");
        }
        catch (OperationCanceledException)
        {
            // The router is stopping.
        }
    }

    private async Task WaitUntilAsync(Func<bool> condition, CancellationToken cancellationToken)
    {
        while (!condition())
        {
            await Task.Delay(SubscriptionPoll, Clock, cancellationToken).ConfigureAwait(false);
        }
    }

    private void Enqueue(RouterMode mode, RouterModeReason reason)
    {
        RouterTelemetry.CountModeChange(mode, reason);
        _notifications.Enqueue((mode, reason));
    }

    /// <summary>One dispatcher at a time keeps the order, on a task of its own that a stop does not wait for; a handler that calls back in leaves its notification to the dispatcher already running.</summary>
    private Task DispatchNotifications() =>
        _notifications.IsEmpty || Interlocked.CompareExchange(ref _dispatching, 1, 0) != 0 ? Task.CompletedTask : Task.Run(DeliverNotifications, CancellationToken.None);

    private void DeliverNotifications()
    {
        do
        {
            try
            {
                while (_notifications.TryDequeue(out var change))
                {
                    try
                    {
                        ModeChanged?.Invoke(change.Mode, change.Reason);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        LogModeHandlerFailed(ex);
                    }
                }
            }
            finally
            {
                Volatile.Write(ref _dispatching, 0);
            }
        }
        while (!_notifications.IsEmpty && Interlocked.CompareExchange(ref _dispatching, 1, 0) == 0);
    }
    private void EnsureLibraryStarting(bool immediate = false)
    {
        if (_libraryFactory is not null && !LibraryStarted && !IsStopped && Interlocked.CompareExchange(ref _startLoop, 1, 0) == 0)
        {
            Run(token => StartLoopAsync(immediate, token));
        }
    }

    private async Task StartLoopAsync(bool immediate, CancellationToken cancellationToken)
    {
        var delay = FirstStartRetry;
        var wait = !immediate;
        var failedBefore = false;
        long? lastFailure = null;
        try
        {
            while (!LibraryStarted && !IsStopped && !cancellationToken.IsCancellationRequested)
            {
                if (wait)
                {
                    await WaitForRetryAsync(delay, lastFailure, cancellationToken).ConfigureAwait(false);
                }

                wait = true;

                // A change of the applied cutovers under the flag starts the schedule again, whether it woke the wait or came while an attempt ran. The change is taken before the state is read, so it is never lost.
                var reset = TakeStartNudge();

                // The bypass flag asks for no library at all, so the factory does not run while it is on and no group has cut over.
                var off = FlagKeepsLibraryOff;
                if (reset || off)
                {
                    delay = FirstStartRetry;
                    failedBefore = false;
                }

                if (off)
                {
                    // No start is tried now, so neither a backed-off delay nor an old failure outlives this: a cutover that applies later starts the library without the backed-off delay, and a host that waits is not told a failure from before.
                    Volatile.Write(ref _lastStartFailure, null);
                    continue;
                }

                var started = await TryStartLibraryAsync(cancellationToken).ConfigureAwait(false);
                _firstAttempt.TrySetResult();
                if (started)
                {
                    return;
                }

                if (failedBefore)
                {
                    delay = NextStartRetry(delay);
                }

                failedBefore = true;
                lastFailure = Clock.GetTimestamp();
            }
        }
        catch (OperationCanceledException)
        {
            // The router is stopping.
        }
        finally
        {
            Volatile.Write(ref _startLoop, 0);
            _firstAttempt.TrySetResult();
        }
    }

    // Ends at the delay, or at a nudge once the first retry delay has passed since the last failed start. The nudge stays completed: the loop takes it right after.
    private async Task WaitForRetryAsync(TimeSpan delay, long? lastFailure, CancellationToken cancellationToken)
    {
        var nudge = Volatile.Read(ref _startNudge);
        using (var wake = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            try
            {
                var delayed = Task.Delay(delay, Clock, wake.Token);
                if (await Task.WhenAny(delayed, nudge.Task).ConfigureAwait(false) == delayed)
                {
                    await delayed.ConfigureAwait(false);
                    return;
                }
            }
            finally
            {
                await wake.CancelAsync().ConfigureAwait(false);
            }
        }

        // A change woke the wait. Two starts are never closer than the first retry delay, whatever the order of a change, its nudge and a failed start,
        // so a change that comes right after a failed start, or one the loop has already acted on, cannot skip that delay.
        if (lastFailure is { } failed && FirstStartRetry - Clock.GetElapsedTime(failed) is var left && left > TimeSpan.Zero)
        {
            await Task.Delay(left, Clock, cancellationToken).ConfigureAwait(false);
        }
    }

    // A change of the applied cutovers is one signal, the completed nudge. Only this loop swaps it for a fresh one, and the swap takes the wake-up and the new retry schedule at once.
    private bool TakeStartNudge()
    {
        var nudge = Volatile.Read(ref _startNudge);
        return nudge.Task.IsCompleted
            && Interlocked.CompareExchange(ref _startNudge, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), nudge) == nudge;
    }

    // An attempt runs from the factory call until its parts are attached or given back.
    private async Task<bool> TryStartLibraryAsync(CancellationToken cancellationToken)
    {
        // A router that began to stop starts no library. It drains its calls before it cancels the background work, and a retry or a cutover can wake the loop in between.
        if (IsStopped)
        {
            return false;
        }

        Volatile.Write(ref _attemptRunning, 1);
        try
        {
            return await RunStartAttemptAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _attemptRunning, 0);
        }
    }

    private async Task<bool> RunStartAttemptAsync(CancellationToken cancellationToken)
    {
        // On its own thread-pool task, so a factory that blocks or never returns holds nothing but itself.
        var attempt = Task.Run(() => _libraryFactory!(cancellationToken), CancellationToken.None);
        LibraryParts parts;
        try
        {
            parts = await attempt.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Fenced: a result that arrives after the stop is released, never used.
            _ = attempt.ContinueWith(
                done => done.IsCompletedSuccessfully ? GiveUpAsync(done.Result) : Task.FromResult(done.Exception),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            StartAttemptFailed(ex);
            return false;
        }

        try
        {
            AttachAll(parts);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            await GiveUpAsync(parts).ConfigureAwait(false);
            StartAttemptFailed(ex);
            return false;
        }

        Volatile.Write(ref _started, parts);
        Volatile.Write(ref _libraryDown, 0);
        Volatile.Write(ref _lastStartFailure, null);
        Volatile.Write(ref _pendingReason, null);
        _libraryStartedOnce.TrySetResult();
        LogLibraryStarted();
        Run(ReconcileInBackground);
        return true;
    }

    private void StartAttemptFailed(Exception exception)
    {
        RouterTelemetry.CountLibraryStartFailed();
        LogLibraryStartFailed(exception);

        // A full fence: the flag read below must not move before this write, or the failure could outlive the flag.
        Interlocked.Exchange(ref _lastStartFailure, exception);

        // The flag may have turned on while the attempt ran, after it cleared the failure: re-read it, so the failure written last does not come back when the flag clears.
        if (FlagKeepsLibraryOff)
        {
            Volatile.Write(ref _lastStartFailure, null);
        }

        // A pending reason that comes back later is a new event.
        Volatile.Write(ref _pendingReason, null);
        StartFailed?.Invoke(exception);
    }

    /// <summary>All caches or none: a failure part way gives back what the earlier ones took.</summary>
    private void AttachAll(LibraryParts parts)
    {
        var prepared = new List<IRouterParticipant.IAttachment>();
        try
        {
            foreach (var participant in Snapshot())
            {
                prepared.Add(participant.Prepare(parts));
            }
        }
        catch
        {
            foreach (var attachment in prepared)
            {
                attachment.Dispose();
            }

            throw;
        }

        foreach (var attachment in prepared)
        {
            attachment.Commit();
        }
    }

    // A start given up after the library armed the stream holds: the node is stopped first, so no acknowledgement can arm them again.
    private async Task GiveUpAsync(LibraryParts parts)
    {
        await StopHostedAsync(parts).ConfigureAwait(false);
        parts.DisarmHolds?.Invoke();
    }

    private async Task StopHostedAsync(LibraryParts parts)
    {
        for (var i = parts.Started.Count - 1; i >= 0; i--)
        {
            try
            {
                using var limit = new CancellationTokenSource(CleanupBound, Clock);
                await BoundedAsync(parts.Started[i].StopAsync(limit.Token), "hosted service stop").ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                LogReleaseFailed(ex);
            }
        }
    }

    /// <summary>A step that ignores its token is left running after the bound, counted and logged, and the next step goes ahead.</summary>
    private async Task BoundedAsync(Task step, string name)
    {
        if (!await BoundedStop.CompletesAsync(step, CleanupBound, Clock).ConfigureAwait(false))
        {
            Interlocked.Increment(ref _unfinishedCleanup);
            RouterTelemetry.CountCleanupTimedOut();
            LogCleanupTimedOut(name);
        }
    }
    [LoggerMessage(Level = LogLevel.Warning, Message = "The router's dispose waits for keys whose write may still land: {Pending}.")]
    private partial void LogPendingWait(string pending);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Router mode is {Mode} ({Reason}).")]
    private partial void LogMode(RouterMode mode, RouterModeReason reason);

    [LoggerMessage(Level = LogLevel.Error, Message = "The library stack could not start; every call stays on the source path and the start is retried.")]
    private partial void LogLibraryStartFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The library stack has not started after the start wait bound and no attempt failed: {Reason}.")]
    private partial void LogLibraryStartPending(string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "The library stack started.")]
    private partial void LogLibraryStarted();

    [LoggerMessage(Level = LogLevel.Warning, Message = "Calls started in {Mode} mode were still running after the source timeout; the mode change went ahead.")]
    private partial void LogDrainTimedOut(string mode);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router stays in bypass: the library subscriptions or pending writes did not settle within the source timeout; it tries again.")]
    private partial void LogLeaveTimedOut();

    [LoggerMessage(Level = LogLevel.Warning, Message = "Releasing the library stack failed on one step; the rest went ahead.")]
    private partial void LogReleaseFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cleanup step {Step} did not finish in its bound and was left running.")]
    private partial void LogCleanupTimedOut(string step);

    [LoggerMessage(Level = LogLevel.Error, Message = "A ModeChanged handler threw.")]
    private partial void LogModeHandlerFailed(Exception exception);
}
