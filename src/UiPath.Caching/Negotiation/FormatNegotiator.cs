using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Negotiation;

/// <summary>Turns what the node list shows into which serializers, events and frames are written now. A format is written only while every advertisement lists it and no live node is unaccounted for, and only after that has held for <see cref="FormatNegotiationOptions.UpgradeHold"/> since the reading nodes last gained a member. The first node that cannot read it stops the writes at once; a node that leaves never does.</summary>
internal sealed partial class FormatNegotiator : IEffectiveFormat, IEventWrites, IEntryFrameWrites
{
    public const string ReasonUnaccountedGroup = "unaccounted_group";
    public const string ReasonMissingFormat = "missing_format";
    public const string ReasonNoView = "no_view";
    public const string ReasonViewStale = "view_stale";
    public const string ReasonTransportUnknown = "transport_unknown";
    public const string ReasonUnaccountedSubscriber = "unaccounted_subscriber";
    public const string ReasonSubscriberDeficit = "subscriber_deficit";
    public const string ReasonGated = "format_gate";
    public const string BlockerKind = "kind";
    public const string BlockerNodes = "nodes";
    public const string BlockerUnaccountedSubscriberChannels = "unaccounted_subscriber_channels";
    public const string BlockerMissingSubscriberChannels = "missing_subscriber_channels";

    // Not a reason to fall back: the Pub/Sub count has not yet shown the same thing twice, so a format in use stays and one not in use waits.
    private const string ReasonSettling = "settling";

    private readonly Slot[] _slots;
    private readonly int _eventSlot;
    private readonly int _frameSlot;
    private readonly int _preciseFrameSlot;
    private readonly int _stampFrameSlot;
    private readonly WriteStampClock? _stampClock;
    private readonly string? _removalToken;
    private readonly FormatNegotiationOptions _options;
    private readonly TimeProvider _clock;
    private readonly ICachingTelemetryProvider _telemetry;
    private readonly ILogger _logger;
    private readonly IFormatWriteGate? _writeGate;
    private readonly Lock _gate = new();
    private readonly long?[] _candidateSince;
    private readonly bool[] _suspended;
    private readonly long[] _closedAt;
    private readonly string?[] _reasons;
    private HashSet<string> _readers = [];
    private volatile Snapshot _snapshot;
    private long _lastView;
    private long _generation;
    private int _unstampedLogged;
    private long? _graceStart;
    private bool _hasView;
    private bool _failed;
    private ReplayView _replayView = ReplayView.None;
    private long _replayGeneration;
    private Action? _viewed;
    private string _blocking = string.Empty;
    private string? _uncountable;

    public FormatNegotiator(
        IEnumerable<DesiredWrite> desired,
        FormatNegotiationOptions options,
        TimeProvider clock,
        ICachingTelemetryProvider? telemetry = null,
        ILogger? logger = null,
        IReadOnlyList<string>? eventTokens = null,
        IFormatWriteGate? writeGate = null,
        IReadOnlyList<string>? frameTokens = null,
        IReadOnlyList<string>? preciseFrameTokens = null,
        IReadOnlyList<string>? stampFrameTokens = null,
        WriteStampClock? stampClock = null,
        string? removalToken = null)
    {
        options.Validate();
        _writeGate = writeGate;
        _slots =
        [
            .. desired.Select(d => new Slot(d.Writer, d.Tokens, d.Policies, d.Others)),
            .. eventTokens is null ? [] : new[] { new Slot(null, eventTokens, [], []) },
            .. frameTokens is null ? [] : new[] { new Slot(null, frameTokens, [], [], IsFrame: true) },
            .. preciseFrameTokens is null ? [] : new[] { new Slot(null, preciseFrameTokens, [], [], IsFrame: true) },
            .. stampFrameTokens is null ? [] : new[] { new Slot(null, stampFrameTokens, [], [], IsFrame: true) },
        ];
        var next = _slots.Length;
        _stampFrameSlot = stampFrameTokens is null ? -1 : --next;
        _stampClock = stampClock;
        _removalToken = removalToken;
        _preciseFrameSlot = preciseFrameTokens is null ? -1 : --next;
        _frameSlot = frameTokens is null ? -1 : --next;
        _eventSlot = eventTokens is null ? -1 : next - 1;
        _options = options;
        _clock = clock;
        _telemetry = telemetry ?? NullTelemetryProvider.Instance;
        _logger = logger ?? NullLogger.Instance;
        _candidateSince = new long?[_slots.Length];
        _suspended = new bool[_slots.Length];
        _closedAt = new long[_slots.Length];
        _reasons = new string?[_slots.Length];
        Array.Fill(_reasons, ReasonNoView);
        _snapshot = Publish(new bool[_slots.Length], 0);
    }

    /// <summary>Whether events are written in the event format now; always <see langword="false"/> for a node not set to write them.</summary>
    public bool Writes
    {
        get
        {
            var snapshot = _snapshot;
            return _eventSlot >= 0 && snapshot.Writers[_eventSlot].Allowed && _clock.GetElapsedTime(snapshot.Stamp) <= _options.MaxViewAge;
        }
    }

    public bool WritesFrames => FrameAllowed(_frameSlot);

    public bool Gated => _writeGate is not null;

    bool IEntryFrameWrites.Configured => _frameSlot >= 0;

    bool IEntryFrameWrites.Allowed => WritesFrames;

    bool IEntryFrameWrites.PreciseAllowed => WritesFrames && FrameAllowed(_preciseFrameSlot);

    bool IEntryFrameWrites.StampAllowed => _stampClock is not null && WritesFrames && FrameAllowed(_stampFrameSlot);

    WriteStampClock? IEntryFrameWrites.StampClock => _stampClock;

    ReplayView IEntryFrameWrites.ReplayView => Volatile.Read(ref _replayView);

    /// <summary>Runs for each write that goes out with no stamp while the option is on: a node that does not read stamps, or a clock not known to be close to the server's. A seam for tests, so the write path keeps no shared counter.</summary>
    internal Action? OnUnstampedWrite { get; set; }

    /// <summary>Reads the node list now; set by the service that reads it.</summary>
    internal Func<CancellationToken, Task>? ViewReader { get; set; }

    long IEntryFrameWrites.WriteStampNow()
    {
        if (_stampClock is not { } stamps)
        {
            return 0;
        }

        var stamp = stamps.Stamp();
        if (stamp != 0 && WritesFrames && FrameAllowed(_stampFrameSlot))
        {
            return stamp;
        }

        NoteUnstamped(stamps, stamp != 0);
        return 0;
    }

    Task IEntryFrameWrites.ReadViewAsync(CancellationToken cancellationToken) => ViewReader?.Invoke(cancellationToken) ?? Task.CompletedTask;

    long IEntryFrameWrites.NoteStampNow() => _stampClock is { WithinCut: true } stamps ? stamps.Now() : 0;

    IDisposable IEntryFrameWrites.OnView(Action handler)
    {
        Action? seen;
        do
        {
            seen = Volatile.Read(ref _viewed);
        }
        while (Interlocked.CompareExchange(ref _viewed, seen + handler, seen) != seen);

        return new ViewHandle(this, handler);
    }

    TResult IEntryFrameWrites.WithPreciseFrameWrite<TResult>(Func<bool, TResult> submit)
    {
        // Observe and submission share a lock. The callback starts the send without waiting for its reply.
        lock (_gate)
        {
            return submit(WritesFrames && FrameAllowed(_preciseFrameSlot));
        }
    }

    public bool Allows(ICacheValueSerializer writer)
    {
        var snapshot = _snapshot;
        var writers = snapshot.Writers;
        for (var i = 0; i < writers.Length; i++)
        {
            if (ReferenceEquals(writers[i].Writer, writer))
            {
                // A view that stopped refreshing, without failing, decays on its own: the age is checked here, off the cached stamp and the injected clock.
                return writers[i].Allowed && _clock.GetElapsedTime(snapshot.Stamp) <= _options.MaxViewAge && GateOpen(i, snapshot.Generation);
            }
        }

        return false;
    }

    public void Observe(NodeListView view)
    {
        lock (_gate)
        {
            var now = _clock.GetTimestamp();
            if (_failed)
            {
                // Peers need a moment to advertise again after Redis came back; what they failed to say meanwhile is not an answer.
                _graceStart = now;
                _failed = false;
            }

            var grace = _graceStart is { } start && _clock.GetElapsedTime(start, now) < TimeSpan.FromTicks(_options.AdvertiseInterval.Ticks * 2);
            // Something that subscribed to take the place of a claim that was still fresh is a join too, though it advertised nothing.
            var joined = view.Readers.Any(reader => !_readers.Contains(reader)) || view.Subscribers is { Replaced: true };
            _readers = [.. view.Readers];
            _hasView = true;
            _lastView = now;
            var allowed = new bool[_slots.Length];
            var previous = _snapshot.Writers;
            var previousGeneration = _snapshot.Generation;
            for (var i = 0; i < _slots.Length; i++)
            {
                // A node that joins ends what a departure held back: the format then waits for the hold like any other.
                _suspended[i] &= !joined;
                // Not cleared here: a closure ends with the snapshot it was seen against, which readers keep until the replacement is published.
                var closed = _closedAt[i] >= previousGeneration;
                if (closed)
                {
                    _suspended[i] = false;
                    _candidateSince[i] = null;
                }

                _reasons[i] = Block(_slots[i], view);
                allowed[i] = Decide(i, previous[i].Allowed && !closed, joined, grace, now);
            }

            Transition(previous, allowed);
            _snapshot = Publish(allowed, now);
            Report(view);
            Volatile.Write(ref _replayView, new ReplayView(ReplayVerdictOf(view), ++_replayGeneration));
        }

        _viewed?.Invoke();
    }

    /// <summary>The node list could not be read: the decision stands until <see cref="FormatNegotiationOptions.MaxViewAge"/> has passed since the last view, then JSON.</summary>
    public void ObservationFailed()
    {
        lock (_gate)
        {
            if (!_hasView)
            {
                return;
            }

            _failed = true;
            var age = _clock.GetElapsedTime(_lastView);
            _telemetry.TrackMetric(Metrics.FormatViewAge, age.TotalSeconds);
            Array.Fill(_candidateSince, null);
            if (age <= _options.MaxViewAge)
            {
                return;
            }

            _hasView = false;
            Array.Fill(_suspended, false);
            Array.Fill(_reasons, ReasonViewStale);
            var allowed = new bool[_slots.Length];
            Transition(_snapshot.Writers, allowed);
            _snapshot = Publish(allowed, _snapshot.Stamp);
        }
    }

    private static bool Unreadable(Slot want, NodeAdvertisement ad)
    {
        if (want.IsEvent)
        {
            // An advertisement that lists no event formats is from a build that did not know them, so it reads JSON at most.
            return ad.EventReads is null || !want.Tokens.All(ad.EventReads.Contains);
        }

        if (!want.Tokens.All(ad.ValueReads.Contains))
        {
            return true;
        }

        return !want.IsFrame && ad.Strict.Any(entry => entry.Value.Contains(NodeAdvertisement.NoSniff) || (!want.Others.Contains(entry.Key) && !want.Tokens.All(entry.Value.Contains)));
    }

    private static string? SubscriberReason(NodeListView view, bool attested, bool frame)
    {
        if (view.Subscribers is not { } subscribers || (attested && !frame))
        {
            return null;
        }

        return subscribers switch
        {
            { Known: false } => attested ? null : ReasonTransportUnknown,
            { Unaccounted: true } => ReasonUnaccountedSubscriber,
            { Short: true } => ReasonSubscriberDeficit,
            { Settled: false } => ReasonSettling,
            _ => null,
        };
    }

    // Said once, and only for a cause that stays: scripts the server refuses, a clock whose newest sample is not within the cut, or a node list that blocks the stamp. The upgrade hold, a list still settling, a clock with no sample yet, a sample that is old and a clock that stepped since it are the rollout or pass at the next tick, and say nothing.
    private void NoteUnstamped(WriteStampClock stamps, bool clockUsable)
    {
        OnUnstampedWrite?.Invoke();
        if (Volatile.Read(ref _unstampedLogged) != 0)
        {
            return;
        }

        var reason = UnstampedReason(stamps, clockUsable);
        if (reason is not null && Interlocked.Exchange(ref _unstampedLogged, 1) == 0)
        {
            LogUnstampedWrites(reason);
        }
    }

    private string? UnstampedReason(WriteStampClock stamps, bool clockUsable)
    {
        if (!clockUsable)
        {
            if (stamps.ScriptsRefused)
            {
                return "the server refused the node list scripts, so the clock gets no sample";
            }

            return stamps.Sampled && !stamps.WithinCut ? "its clock is not within 1 second of the server's" : null;
        }

        if (_stampFrameSlot >= 0 && _reasons[_stampFrameSlot] is { } blocked and not (ReasonNoView or ReasonSettling))
        {
            return $"the node list blocks it ({blocked})";
        }

        return null;
    }

    // The attestation is ignored: it vouches for nodes that read frames, not for nodes whose removals leave a tombstone, and a silent node that deletes outright is the one that matters.
    private ReplayVerdict ReplayVerdictOf(NodeListView view)
    {
        if (_removalToken is null)
        {
            return ReplayVerdict.Hold;
        }

        if (view.Ads.Any(ad => !ad.Advertisement.ValueReads.Contains(_removalToken)))
        {
            return ReplayVerdict.Drop;
        }

        return view.Blockers.Count > 0 || !view.Complete || SubscriberReason(view, attested: false, frame: false) is not null ? ReplayVerdict.Hold : ReplayVerdict.Open;
    }

    // A closure seen here lasts until a view restarts the hold and publishes its snapshot, so reopening before that never resumes the write: the closure is recorded against the newest snapshot, under the lock the view takes, so it is either counted by that view or stands for the snapshot it publishes.
    private bool FrameAllowed(int slot)
    {
        var snapshot = _snapshot;
        return slot >= 0 && snapshot.Writers[slot].Allowed &&
            _clock.GetElapsedTime(snapshot.Stamp) <= _options.MaxViewAge && GateOpen(slot, snapshot.Generation);
    }

    private bool GateOpen(int slot, long generation)
    {
        if (_writeGate is null)
        {
            return true;
        }

        if (Volatile.Read(ref _closedAt[slot]) >= generation)
        {
            return false;
        }

        if (GatedFrameWrites.HoldOf(_writeGate, _logger) is null)
        {
            return true;
        }

        lock (_gate)
        {
            _closedAt[slot] = Math.Max(_closedAt[slot], _snapshot.Generation);
        }

        return false;
    }

    private string? Block(Slot want, NodeListView view)
    {
        // What an advertisement says it cannot read comes first: no grace after an outage and no attestation excuses it.
        if (view.Ads.Any(stored => Unreadable(want, stored.Advertisement)))
        {
            return ReasonMissingFormat;
        }

        // An outside condition on the format, asked on every view and again on every write, so a gate that closes stops writes at once and one that opens still waits out the hold.
        if (!want.IsEvent && _writeGate is not null && GatedFrameWrites.HoldOf(_writeGate, _logger) is not null)
        {
            return ReasonGated;
        }

        var attested = _options.AssumeAllNodesCanRead;
        if (!view.Complete)
        {
            if (!attested)
            {
                return ReasonTransportUnknown;
            }
        }
        else if (view.Ads.Count == 0)
        {
            return ReasonNoView;
        }

        // The attestation covers silent nodes for the serializer and event slots.
        if (view.Blockers.Count > 0 && (!attested || want.IsFrame))
        {
            return ReasonUnaccountedGroup;
        }

        return SubscriberReason(view, attested, want.IsFrame);
    }

    private bool Decide(int i, bool wasAllowed, bool joined, bool grace, long now)
    {
        if (_reasons[i] is ReasonNoView or ReasonUnaccountedGroup or ReasonUnaccountedSubscriber && grace && wasAllowed)
        {
            _reasons[i] = null;
            return true;
        }

        if (_reasons[i] is ReasonSettling)
        {
            // A blip pauses the hold, it does not restart it: only a join, or a format a node cannot read, does.
            _reasons[i] = null;
            if (joined)
            {
                _candidateSince[i] = null;
            }

            return wasAllowed;
        }

        if (_reasons[i] is ReasonSubscriberDeficit)
        {
            // A departure, not a join: the format is not written, and the hold it had earned is kept for when the count adds up again.
            _suspended[i] |= wasAllowed && !joined;
            if (joined)
            {
                _candidateSince[i] = null;
            }

            return false;
        }

        if (_reasons[i] is not null)
        {
            _suspended[i] = false;
            _candidateSince[i] = null;
            return false;
        }

        if (wasAllowed)
        {
            return true;
        }

        if (_suspended[i] && !joined)
        {
            // The count adds up again: what was written before the node went away resumes, without a new hold.
            _suspended[i] = false;
            return true;
        }

        return HoldElapsed(i, joined, now);
    }

    private bool HoldElapsed(int i, bool joined, long now)
    {
        if (_candidateSince[i] is null || joined)
        {
            _candidateSince[i] = now;
        }

        return _clock.GetElapsedTime(_candidateSince[i]!.Value, now) >= _options.UpgradeHold;
    }

    private bool ExtendsFrames(int i) => i == _preciseFrameSlot || i == _stampFrameSlot;

    private void ReportFallback(int i)
    {
        var slot = _slots[i];
        var kind = slot.Kind;
        _telemetry.TrackMetric(
            Metrics.FormatFallback,
            1,
            slot.Writer is null
                ? [new("reason", _reasons[i] ?? ReasonNoView), new("kind", kind)]
                : [new("reason", _reasons[i] ?? ReasonNoView), new("kind", kind), new("policy", string.Join(',', slot.Policies))]);
        if (slot.IsFrame)
        {
            LogFrameWritesStopped(_reasons[i]);
        }
        else
        {
            LogFormatFallsBack(kind, string.Join('+', slot.Tokens), _reasons[i]);
        }
    }

    private void Transition(WriterState[] previous, bool[] allowed)
    {
        for (var i = 0; i < allowed.Length; i++)
        {
            // The precise and stamp slots extend ordinary frame writes, whose slot owns the fallback to JSON.
            if (ExtendsFrames(i))
            {
                continue;
            }

            if (previous[i].Allowed && !allowed[i])
            {
                ReportFallback(i);
            }
            else if (!previous[i].Allowed && allowed[i])
            {
                LogFormatWritten(_slots[i].Kind, string.Join('+', _slots[i].Tokens));
            }
        }
    }

    private void Report(NodeListView view)
    {
        _telemetry.TrackMetric(Metrics.FormatViewAge, 0);
        _telemetry.TrackMetric(Metrics.FormatNodes, view.Ads.Count, [new("state", "live")]);
        var unknown = view.Subscribers?.Surplus ?? 0;
        _telemetry.TrackMetric(Metrics.FormatNodes, view.Blockers.Count + unknown, [new("state", "blocking")]);
        ReportBlocking(view);
        var current = _snapshot.Writers;
        for (var i = 0; i < _slots.Length; i++)
        {
            var slot = _slots[i];
            var format = new KeyValuePair<string, string>("format", string.Join('+', slot.Tokens));
            _telemetry.TrackMetric(
                Metrics.FormatEffective,
                current[i].Allowed ? 1 : 0,
                slot.Writer is null
                    ? [new("kind", slot.Kind), format]
                    : [new("kind", slot.Kind), new("policy", string.Join(',', slot.Policies)), format]);
        }
    }

    // Who blocks goes to the log and to Caching.Stats.FormatBlockers when the set changes, and never to the uipath.caching.format.* metrics, whose tags are bounded:
    // node ids are not, so a backend that turns a metric's tags into dimensions would see as many as there are nodes.
    private void ReportBlocking(NodeListView view)
    {
        ReportUncountable(view.Subscribers);
        var blocking = string.Join(", ", view.Blockers);
        var channels = string.Join(", ", view.Subscribers?.Channels ?? []);
        var missing = string.Join(", ", view.Subscribers?.ShortChannels ?? []);
        var key = blocking + "|" + channels + "|" + missing;
        if (key == _blocking)
        {
            return;
        }

        _blocking = key;
        if (blocking.Length > 0)
        {
            LogNodesWithoutAdvertisement(blocking);
            _telemetry.TrackMetric(Metrics.FormatBlockers, view.Blockers.Count, [new(BlockerKind, BlockerNodes)]);
        }

        if (channels.Length > 0)
        {
            LogUnaccountedSubscribers(channels);
            _telemetry.TrackMetric(Metrics.FormatBlockers, view.Subscribers!.Surplus, [new(BlockerKind, BlockerUnaccountedSubscriberChannels)]);
        }

        if (missing.Length > 0)
        {
            LogShortChannels(missing);
            _telemetry.TrackMetric(Metrics.FormatBlockers, view.Subscribers!.ShortChannels!.Count, [new(BlockerKind, BlockerMissingSubscriberChannels)]);
        }
    }

    // Once per change: a node that cannot count Pub/Sub subscribers stays on JSON, and nothing else says why.
    private void ReportUncountable(SubscriberReading? subscribers)
    {
        var why = subscribers is { Known: false } ? subscribers.Why ?? "the subscribers cannot be counted" : null;
        if (why == _uncountable)
        {
            return;
        }

        if (why is not null)
        {
            LogSubscribersUncountable(why);
        }
        else
        {
            LogSubscribersCountable();
        }

        _uncountable = why;
    }

    private Snapshot Publish(bool[] allowed, long stamp)
    {
        var writers = new WriterState[_slots.Length];
        for (var i = 0; i < writers.Length; i++)
        {
            writers[i] = new(_slots[i].Writer, allowed[i]);
        }

        return new(writers, stamp, ++_generation);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "WriteStamp is on, but this node writes no stamps: {Reason}. Writes go out as before, and a replay of a write that missed the shared tier cannot tell them from an older one.")]
    private partial void LogUnstampedWrites(string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Entry frame writes stopped: {Reason}.")]
    private partial void LogFrameWritesStopped(string? reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The {Kind} format {Format} falls back to JSON: {Reason}.")]
    private partial void LogFormatFallsBack(string kind, string format, string? reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "The {Kind} format {Format} is now written.")]
    private partial void LogFormatWritten(string kind, string format);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Nodes live on a stream without an advertisement, so not sent a non-JSON format: {Nodes}.")]
    private partial void LogNodesWithoutAdvertisement(string nodes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Subscribers no advertisement accounts for on Pub/Sub channels or patterns, so not sent a non-JSON format: {Channels}. Pattern subscriptions are counted for the whole server, other apps' included; set FormatNegotiation:AssumeAllNodesCanRead to attest that every node reads the format.")]
    private partial void LogUnaccountedSubscribers(string channels);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Pub/Sub channels with fewer subscribers than the advertisements claim, so not sent a non-JSON format until the claims expire: {Channels}.")]
    private partial void LogShortChannels(string channels);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Pub/Sub subscribers cannot be counted ({Why}), so writes stay JSON. Set FormatNegotiation:AssumeAllNodesCanRead to attest that every node reads them.")]
    private partial void LogSubscribersUncountable(string why);

    [LoggerMessage(Level = LogLevel.Information, Message = "Pub/Sub subscribers can be counted again.")]
    private partial void LogSubscribersCountable();

    private sealed record Slot(
        ICacheValueSerializer? Writer,
        IReadOnlyList<string> Tokens,
        IReadOnlyCollection<string> Policies,
        IReadOnlyCollection<string> Others,
        bool IsFrame = false)
    {
        public bool IsEvent => Writer is null && !IsFrame;

        public string Kind
        {
            get
            {
                if (IsFrame)
                {
                    return "frame";
                }

                return IsEvent ? "event" : "value";
            }
        }
    }

    private sealed record WriterState(ICacheValueSerializer? Writer, bool Allowed);

    private sealed record Snapshot(WriterState[] Writers, long Stamp, long Generation);

    private sealed class ViewHandle(FormatNegotiator owner, Action handler) : IDisposable
    {
        public void Dispose()
        {
            Action? seen;
            do
            {
                seen = Volatile.Read(ref owner._viewed);
            }
            while (Interlocked.CompareExchange(ref owner._viewed, seen - handler, seen) != seen);
        }
    }
}
