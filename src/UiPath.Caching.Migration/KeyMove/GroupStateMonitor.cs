using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The snapshot loop of a node: reads the state of every registered group at startup (retrying until the answer is definitive), keeps relevant groups polled, and answers <see cref="RulesFor"/> from memory, so no hot path reads Redis.</summary>
internal sealed class GroupStateMonitor(IStateReader reader, KeyMoveStateOptions options, TimeProvider time, Action<string, string>? alert = null) : IAckedIdentitySource
{
    private readonly ConcurrentDictionary<string, GroupTracker> _groups = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Task> _catchUps = new(StringComparer.Ordinal);
    private CancellationTokenSource? _stop;
    private Task[] _loops = [];

    /// <summary>Raised after a read that changed the group's state record or answer.</summary>
    internal event Action<string>? ViewChanged;

    internal Action<Task>? PollScheduled { get; init; }

    internal ISchedulePoint Schedule { get; init; } = NoSchedulePoint.Instance;

    private IInstanceStateReader InstanceReader =>
        reader as IInstanceStateReader ?? throw new NotSupportedException("The state reader has no source instance.");

    public void Start(IEnumerable<GroupRegistration> registrations, CancellationToken cancellationToken)
    {
        if (_stop is not null)
        {
            throw new InvalidOperationException("The monitor is already running; stop it before it is started again.");
        }

        var list = registrations.ToArray();
        _ = Register(list);

        // A monitor that was stopped keeps its trackers, and every one of them is polled again.
        var trackers = list.Select(r => _groups[r.Name]).Distinct().ToArray();
        _stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = _stop.Token;
        _loops = [.. trackers.Select(t => Task.Run(() => RunAsync(t, token), CancellationToken.None))];
    }

    public async Task StopAsync()
    {
        if (_stop is null)
        {
            return;
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(_loops).ConfigureAwait(false);
        _stop.Dispose();
        _stop = null;
        _loops = [];
    }

    public GroupRules RulesFor(string group) =>
        _groups.TryGetValue(group, out var tracker) ? GroupRuleEvaluator.Evaluate(tracker.View(), options) : GroupRules.Unaffected;

    /// <summary>How many state reads of the group the node made; 0 for a group it does not follow.</summary>
    public long StateReads(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.Reads : 0;

    /// <summary>True once the node has made a definitive read of the group's state; false before it, and for a group the monitor does not track.</summary>
    public bool HasRead(string group) => _groups.TryGetValue(group, out var tracker) && tracker.View().SinceRead is not null;

    /// <summary>The state the node last read for the group, whether or not it acts on it yet; null for none.</summary>
    public StateRecord? CurrentState(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.View().State : null;

    /// <summary>The state an instance move client acts on: <see cref="GroupTracker.FollowedState"/>.</summary>
    public StateRecord? FollowedState(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.FollowedState() : null;

    /// <summary>True while no state read of the group has ended; false for a group the monitor does not track.</summary>
    public bool Unanswered(string group) => _groups.TryGetValue(group, out var tracker) && tracker.Unanswered;

    /// <summary>True once the node adopted a durable done snapshot of an instance move with <c>lswept</c> and <c>rel</c>; it stays true.</summary>
    public bool SrcRetired(string group) => _groups.TryGetValue(group, out var tracker) && tracker.View().SrcRetired;

    /// <summary>The age of the node's oldest snapshot among its fast-polled relevant groups; null when it has none, or when one has not read yet.</summary>
    public TimeSpan? SnapshotAge()
    {
        TimeSpan? oldest = null;
        foreach (var tracker in _groups.Values)
        {
            var view = tracker.View();
            if (!GroupRuleEvaluator.IsRelevant(view) || GroupRuleEvaluator.PollInterval(view, options) != options.PollInterval)
            {
                // A slow poll must not make the node look stale.
                continue;
            }

            if (view.SinceRead is not { } age)
            {
                return null;
            }

            oldest = oldest is { } held && held > age ? held : age;
        }

        return oldest;
    }

    public bool Acknowledge(string group, long ep, string id) =>
        _groups.TryGetValue(group, out var tracker) && tracker.Acknowledge(ep, id);

    public bool KnowsNoState(string group) => _groups.TryGetValue(group, out var tracker) && tracker.KnowsNoState;

    public AckedIdentity? AckedFor(string group)
    {
        if (!_groups.TryGetValue(group, out var tracker) || tracker.Acknowledged is not { } acked)
        {
            return null;
        }

        var rules = GroupRuleEvaluator.Evaluate(tracker.View(), options);
        return rules.WithdrawAcks || rules.Alerts.Contains("identity_conflict") || rules.Alerts.Contains("commit_mismatch")
            ? null
            : new AckedIdentity(acked.Ep, acked.Id, acked.State, acked.Direction);
    }

    /// <summary>Returns null when the group needs no more polling.</summary>
    internal async Task<TimeSpan?> StepAsync(string group, CancellationToken cancellationToken)
    {
        var tracker = _groups[group];
        var read = await ReadAndAlertAsync(group, tracker, cancellationToken).ConfigureAwait(false);
        if (!read)
        {
            return options.RetryInterval;
        }

        var view = tracker.View();
        if (GroupRuleEvaluator.IsRelevant(view))
        {
            return GroupRuleEvaluator.PollInterval(view, options);
        }

        return tracker.Registration.Flagged ? options.SlowPollInterval : null;
    }

    /// <summary>Reads the group's state now, so a caller that just wrote it is not answered by the view of the last poll.</summary>
    internal async Task RefreshAsync(string group, CancellationToken cancellationToken)
    {
        if (_groups.TryGetValue(group, out var tracker))
        {
            await ReadAndAlertAsync(group, tracker, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Reads the group's state now for a write the server refused under an identity this node does not know yet, unless the last read is younger than <paramref name="reuse"/>; callers that come while that read runs share it.</summary>
    internal async Task CatchUpAsync(string group, TimeSpan reuse, CancellationToken cancellationToken)
    {
        if (!_groups.TryGetValue(group, out var tracker) || tracker.View().SinceRead < reuse)
        {
            return;
        }

        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = _catchUps.GetOrAdd(group, read.Task);
        if (!ReferenceEquals(running, read.Task))
        {
            await running.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await ReadAndAlertAsync(group, tracker, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _catchUps.TryRemove(new KeyValuePair<string, Task>(group, read.Task));
            read.SetResult();
        }
    }

    internal List<GroupTracker> Register(IEnumerable<GroupRegistration> registrations)
    {
        var made = new List<GroupTracker>();
        foreach (var registration in registrations)
        {
            MoveKeyNames.ValidateName(registration.Name, nameof(registrations));
            var tracker = new GroupTracker(registration, time);
            if (_groups.TryAdd(registration.Name, tracker))
            {
                made.Add(tracker);
            }
        }

        return made;
    }

    private static bool NeedsSample(GroupView view) => view.Answer != StateAnswer.Present || view.Conflict is not null;

    private static bool CanReuseInstanceSample(GroupView before, StateRecord? record) =>
        !NeedsSample(before) && !before.DstReadFailed && before.SrcReadAlert is null &&
        before.State is { Durable: true } prior && record is { Durable: true } &&
        record.Ep == prior.Ep && record.Id == prior.Id;

    // A Src that refuses the probe (ACL or unknown command), or a reader with no Src side, cannot give evidence however often it is retried.
    private static string SourceAlert(Exception? ex) =>
        ex is NotSupportedException || (ex is not null && RedisUtils.IsServerRefusal(ex)) ? KeyMoveGateIds.SrcProbeUnsupported : KeyMoveGateIds.SrcUnreachable;

    private async Task<bool> ReadAndAlertAsync(string group, GroupTracker tracker, CancellationToken cancellationToken)
    {
        bool read;
        bool changed;
        IReadOnlyList<string> newAlerts;
        await tracker.Reading.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var before = tracker.View();
            read = await ReadSnapshotAsync(group, tracker, cancellationToken).ConfigureAwait(false);
            var after = tracker.View();
            changed = before.Answer != after.Answer || !StateRecord.SameContent(before.State, after.State);
            var alerts = GroupRuleEvaluator.Evaluate(after, options).Alerts;
            await Schedule.AtAsync(SchedulePointStep.AlertTake).ConfigureAwait(false);
            newAlerts = tracker.TakeNewAlerts(alerts);
        }
        finally
        {
            tracker.Reading.Release();
        }

        // Outside the hold, so a handler that refreshes the group does not wait on this read.
        if (changed)
        {
            ViewChanged?.Invoke(group);
        }

        foreach (var code in newAlerts)
        {
            Notify(tracker.Registration.Name, code);
        }

        return read;
    }

    private async Task<bool> ReadSnapshotAsync(string group, GroupTracker tracker, CancellationToken cancellationToken)
    {
        var before = tracker.View();
        if (tracker.Registration.InstanceMove)
        {
            return await ReadInstanceSnapshotAsync(group, tracker, before, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            var sampling = NeedsSample(before);
            var listed = tracker.Registration.Listed;
            var sample = sampling ? await SampleAsync(group, listed, cancellationToken).ConfigureAwait(false) : null;
            var record = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
            if (sampling)
            {
                if (record is not null && !listed)
                {
                    sample = await reader.SampleAsync(group, cancellationToken).ConfigureAwait(false);
                    record = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
                }

                tracker.Probed(sample);
            }

            tracker.Read(record);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (before.Answer == StateAnswer.Unknown)
            {
                await TryProbeAsync(tracker, cancellationToken).ConfigureAwait(false);
            }

            return false;
        }
    }

    private async Task<bool> ReadInstanceSnapshotAsync(string group, GroupTracker tracker, GroupView before, CancellationToken cancellationToken)
    {
        try
        {
            var record = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
            if (CanReuseInstanceSample(before, record))
            {
                tracker.Read(record);
                return true;
            }

            var sampleAll = tracker.Registration.Listed || record is not null || before.SrcRetired;
            var evidence = await TrySampleInstanceAsync(tracker, sampleAll, before.SrcRetired, cancellationToken).ConfigureAwait(false);
            if (evidence is null)
            {
                return false;
            }

            // Read after the sample so a concurrent transition can only make the state newer.
            record = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
            if (record is not null && !sampleAll)
            {
                evidence = await TrySampleInstanceAsync(tracker, true, before.SrcRetired, cancellationToken).ConfigureAwait(false);
                if (evidence is null)
                {
                    return false;
                }

                record = await reader.ReadAsync(group, cancellationToken).ConfigureAwait(false);
            }

            var (sample, srcAlert) = evidence.Value;
            if (record is null && srcAlert is null && sample is { Durable: true, State: KeyMoveStates.Done, Conflicting: false } && tracker.NeedsFormatCheck(sample))
            {
                await CheckFinishedFormatMoveAsync(tracker, sample, cancellationToken).ConfigureAwait(false);
            }

            tracker.Probed(sample, srcAlert);
            tracker.Read(record);
            return srcAlert is null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            tracker.ReadFailed();
            if (!before.SrcRetired)
            {
                await TryProbeAsync(tracker, cancellationToken).ConfigureAwait(false);
            }

            return false;
        }
    }

    private Task<ControlSample?> SampleAsync(string group, bool allMasters, CancellationToken cancellationToken) =>
        allMasters ? reader.SampleAsync(group, cancellationToken) : reader.ProbeAsync(group, cancellationToken);

    private async Task<(ControlSample? Sample, string? SrcAlert)?> TrySampleInstanceAsync(GroupTracker tracker, bool allMasters, bool srcRetired, CancellationToken cancellationToken)
    {
        try
        {
            var group = tracker.Registration.Name;
            var sample = srcRetired
                ? await InstanceReader.SampleDestinationAsync(group, cancellationToken).ConfigureAwait(false)
                : await SampleAsync(group, allMasters, cancellationToken).ConfigureAwait(false);
            return (sample, null);
        }
        catch (TwoServerStateReader.SourceSampleUnavailableException ex)
        {
            return (ex.Destination, SourceAlert(ex.InnerException));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A Dst that answers but cannot be sampled is handled like one that cannot be read: the Src record decides while nPop is 0.
            tracker.ReadFailed(sampling: true);
            if (ex is NotSupportedException)
            {
                // The reader has no instance sides: a wiring error, not an unreachable Dst.
                tracker.SourceProbeFailed(KeyMoveGateIds.SrcProbeUnsupported);
            }
            else if (!srcRetired)
            {
                await TryProbeAsync(tracker, cancellationToken).ConfigureAwait(false);
            }

            return null;
        }
    }

    // A failed or unfinished check is not remembered: the sample fails closed until a later poll checks it.
    private async Task CheckFinishedFormatMoveAsync(GroupTracker tracker, ControlSample sample, CancellationToken cancellationToken)
    {
        try
        {
            tracker.FormatChecked(sample, await InstanceReader.CheckFormatMoveAsync(tracker.Registration.Name, sample.Id, cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Left to the next poll.
        }
    }

    private async Task TryProbeAsync(GroupTracker tracker, CancellationToken cancellationToken)
    {
        var instance = tracker.Registration.InstanceMove;
        try
        {
            var group = tracker.Registration.Name;
            var sample = instance
                ? await InstanceReader.ProbeSourceAsync(group, cancellationToken).ConfigureAwait(false)
                : await reader.ProbeAsync(group, cancellationToken).ConfigureAwait(false);
            tracker.Probed(sample);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (instance)
            {
                tracker.SourceProbeFailed(SourceAlert(ex));
            }
        }
    }

    private async Task RunAsync(GroupTracker tracker, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                TimeSpan delay;
                try
                {
                    if (await StepAsync(tracker.Registration.Name, cancellationToken).ConfigureAwait(false) is not { } next)
                    {
                        return;
                    }

                    delay = next;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // A faulted step is reported and tried again; the loop of a group never ends by an error.
                    Notify(tracker.Registration.Name, "monitor_failed");
                    delay = options.RetryInterval;
                }

                var nextPoll = Task.Delay(delay, time, cancellationToken);
                PollScheduled?.Invoke(nextPoll);
                await nextPoll.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Cancellation ends this background loop.
        }
    }

    // The callback belongs to the caller: its failure must not stop the group's loop, so it is swallowed here.
    private void Notify(string group, string code)
    {
        try
        {
            alert?.Invoke(group, code);
        }
        catch (Exception)
        {
            // Ignored on purpose: the alert callback belongs to the caller and its failure must not stop the loop.
        }
    }
}
