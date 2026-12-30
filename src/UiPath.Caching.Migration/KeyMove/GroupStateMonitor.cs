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

    /// <summary>Receives an alert that has a text of its own (group, code, detail) in place of the plain callback.</summary>
    internal Action<string, string, string>? DetailedAlert { get; init; }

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
        foreach (var tracker in trackers)
        {
            // What a tracker sampled in an earlier start is no evidence now: the first read of this one takes its own.
            tracker.ForgetSample();
        }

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

    /// <summary>The rules, with the number of the read whose control sample a release of the streams may stand on, or 0 when the latest snapshot does not itself confirm one: a release rests on that snapshot alone, taken with a sample of its own, never on an older read or a sample kept from an earlier start.</summary>
    public (GroupRules Rules, long Reads) RulesAndReadFor(string group) =>
        _groups.TryGetValue(group, out var tracker) ? Stand(tracker.View()) : (GroupRules.Unaffected, 0);

    /// <summary>Runs <paramref name="apply"/> on the rules and read of the latest snapshot, with no read of the group able to land before it is done: a decision to release is made and applied under one hold, so a newer read always wins. It does not run while a read is under way, and is then false, for the next tick to try again.</summary>
    public bool UnderLatest(string group, Func<GroupRules, long, bool> apply)
    {
        if (!_groups.TryGetValue(group, out var tracker) || !tracker.Reading.Wait(0, CancellationToken.None))
        {
            return false;
        }

        try
        {
            var (rules, reads) = Stand(tracker.View());
            var applied = apply(rules, reads);
            if (applied && reads > 0 && rules.Acting is { } acted && !StreamMoveHold.LastsAt(acted.State))
            {
                // Released on a sample this read took: until the identity changes or the next start, further reads may reuse it.
                tracker.Released(acted);
            }

            return applied;
        }
        finally
        {
            tracker.Reading.Release();
        }
    }

    /// <summary>The text for an alert that names a cause and the fix: set while the group's records show an instance state older than a finished key move; null otherwise.</summary>
    public string? ConflictDetail(string group)
    {
        if (!_groups.TryGetValue(group, out var tracker))
        {
            return null;
        }

        return ConflictDetailOf(group, tracker.View());
    }

    /// <summary>The alerts of a step, without its plain conflict while the diagnosis of the cause is pending, or once the rules of the group's view no longer report that plain conflict: the step was planned on an earlier view, and a diagnosis that finished since has upgraded the reason. The step stays closed on the conflict either way, but does not tell the plain one on, so that the specific reason replaces it instead of following it, or the plain one follows once the read is over.</summary>
    public IReadOnlyList<StageAlert> WithoutPendingConflict(string group, IReadOnlyList<StageAlert> alerts)
    {
        if (!alerts.Any(alert => alert.Code == KeyMoveGateIds.IdentityConflict) || !_groups.TryGetValue(group, out var tracker))
        {
            return alerts;
        }

        var (pending, view) = tracker.ViewWithPendingDiagnosis();
        return pending || !GroupRuleEvaluator.Evaluate(view, options).Alerts.Contains(KeyMoveGateIds.IdentityConflict)
            ? [.. alerts.Where(alert => alert.Code != KeyMoveGateIds.IdentityConflict)]
            : alerts;
    }

    /// <summary>How many state reads of the group the node made; 0 for a group it does not follow.</summary>
    public long StateReads(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.Reads : 0;

    /// <summary>True once the node has made a definitive read of the group's state; false before it, and for a group the monitor does not track.</summary>
    public bool HasRead(string group) => _groups.TryGetValue(group, out var tracker) && tracker.View().SinceRead is not null;

    /// <summary>The state the node last read for the group, whether or not it acts on it yet; null for none.</summary>
    public StateRecord? CurrentState(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.View().State : null;

    /// <summary>The state an instance move client acts on: <see cref="GroupTracker.FollowedState"/>.</summary>
    public StateRecord? FollowedState(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.FollowedState() : null;

    /// <summary>The last durable state the node read; null before the first, and for a group the monitor does not track.</summary>
    public ActedState? LastDurable(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.LastDurable : null;

    /// <summary>True while no state read of the group has ended; false for a group the monitor does not track.</summary>
    public bool Unanswered(string group) => _groups.TryGetValue(group, out var tracker) && tracker.Unanswered;

    /// <summary>How long the node has known the group's state as pending; null when it is durable or not known.</summary>
    public TimeSpan? PendingFor(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.View().DurZeroFor : null;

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

    /// <inheritdoc cref="GroupTracker.Await"/>
    public bool Await(string group, Func<string, bool> settled) => _groups.TryGetValue(group, out var tracker) && tracker.Await(settled);

    /// <inheritdoc cref="GroupTracker.Awaited"/>
    public StateRecord? AwaitedBy(string group) => _groups.TryGetValue(group, out var tracker) ? tracker.Awaited : null;

    public bool KnowsNoState(string group) => _groups.TryGetValue(group, out var tracker) && tracker.KnowsNoState;

    public AckedIdentity? AckedFor(string group)
    {
        if (!_groups.TryGetValue(group, out var tracker) || tracker.Acknowledged is not { } acked)
        {
            return null;
        }

        // The gates that complete a half-committed step of an instance move need the acknowledgement of the state it left, and writes stay closed until it is durable.
        var rules = GroupRuleEvaluator.Evaluate(tracker.View(), options);
        var halfCommitted = !tracker.Registration.InstanceMove && rules.Alerts.Contains("commit_mismatch");
        return rules.WithdrawAcks || halfCommitted || rules.Alerts.Any(KeyMoveGateIds.IsIdentityConflict)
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
            // A refused write is answered by the snapshot alone: the diagnosis of a conflict is left to the poll.
            await ReadAndAlertAsync(group, tracker, cancellationToken, diagnose: false).ConfigureAwait(false);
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

    /// <summary>The same text for a view already taken, so an alert carries the text of the snapshot that raised it.</summary>
    private static string? ConflictDetailOf(string group, GroupView view) =>
        view is { Conflict: KeyMoveGateIds.InstanceStateBeforeKeyMove, State: { } stale, Sample: { } keyMove } ? InstanceStateBeforeKeyMoveAdvice.Describe(group, stale, keyMove.Ep, keyMove.Id) : null;

    // A release stands only on a sample taken in the very read it is decided on: one an earlier read took, or an earlier start kept, is never evidence.
    private static long FreshStamp(GroupView view) => view.SampledReads == view.Reads ? view.SampledReads : 0;

    private static bool NeedsSample(GroupView view) => view.Answer != StateAnswer.Present || view.Conflict is not null;

    private static bool CanReuseInstanceSample(GroupView before, StateRecord? record) =>
        !NeedsSample(before) && before.SampledReads > 0 && !before.DstReadFailed && before.SrcReadAlert is null &&
        before.State is { Durable: true } prior && (StreamMoveHold.LastsAt(prior.State) || before.Released == prior.Identity) && record is { Durable: true } &&
        record.Ep == prior.Ep && record.Id == prior.Id;

    // A Src that refuses the probe (ACL or unknown command), or a reader with no Src side, cannot give evidence however often it is retried.
    private static string SourceAlert(Exception? ex) =>
        ex is NotSupportedException || (ex is not null && RedisUtils.IsServerRefusal(ex)) ? KeyMoveGateIds.SrcProbeUnsupported : KeyMoveGateIds.SrcUnreachable;

    private (GroupRules Rules, long Reads) Stand(GroupView view)
    {
        var rules = GroupRuleEvaluator.Evaluate(view, options);
        if (rules.Acting is not { } acting)
        {
            return (rules, FreshStamp(view));
        }

        // A state that holds the streams is no release: there is no read for it to stand on.
        if (StreamMoveHold.LastsAt(acting.State))
        {
            return (rules, 0);
        }

        return (rules, GroupRuleEvaluator.IsAbsentAfterTerminal(view, options) || GroupRuleEvaluator.ConfirmsTerminal(view, acting, options) ? FreshStamp(view) : 0);
    }

    private async Task<bool> ReadAndAlertAsync(string group, GroupTracker tracker, CancellationToken cancellationToken, bool diagnose = true)
    {
        bool read;
        bool changed;
        IReadOnlyList<(string Code, string? Detail)> raised;
        PriorStateDiagnosis? target;
        await tracker.Reading.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var before = tracker.View();
            read = await ReadSnapshotAsync(group, tracker, cancellationToken).ConfigureAwait(false);
            var after = tracker.View();
            changed = before.Answer != after.Answer || !StateRecord.SameContent(before.State, after.State);

            // The snapshot fails closed under the plain conflict at once, but its alert waits for the key move to be read, so that the specialized reason replaces it instead of following it.
            target = read ? tracker.PriorStateTarget() : null;
            raised = await TakeAlertsAsync(group, tracker, after, deferPlainConflict: target is { Attempted: false }).ConfigureAwait(false);
        }
        finally
        {
            tracker.Reading.Release();
        }

        // Outside the hold, so a handler that refreshes the group does not wait on this read.
        Publish(group, tracker, changed, raised);

        // Only an unused initial enrollment in conflict with a newer done record is read against the source's key move, once per identity, and its answer upgrades the reason alone. The source is read outside the hold; the answer is applied, and the alerts taken, under it, and only if the group still has the view the read was made for: an answer for a view that has been replaced meanwhile is thrown away, and the reader that replaced it makes its own. A read that is not made here is made by the next step, which then raises the alert.
        if (diagnose && target is { } diagnosis)
        {
            var check = await DiagnosePriorStateAsync(tracker, diagnosis.Sample, cancellationToken).ConfigureAwait(false);
            await tracker.Reading.WaitAsync(cancellationToken).ConfigureAwait(false);
            bool applied;
            bool upgraded;
            try
            {
                var plain = tracker.View().Conflict;
                applied = tracker.PriorStateChecked(diagnosis, check);
                var view = tracker.View();
                upgraded = plain != view.Conflict;
                raised = applied ? await TakeAlertsAsync(group, tracker, view).ConfigureAwait(false) : [];
            }
            finally
            {
                tracker.Reading.Release();
            }

            Publish(group, tracker, upgraded, raised);
        }

        return read;
    }

    // The alert code and its text are taken together from the view that raised them: a later read must not change what was raised.
    private async Task<IReadOnlyList<(string Code, string? Detail)>> TakeAlertsAsync(string group, GroupTracker tracker, GroupView view, bool deferPlainConflict = false)
    {
        var alerts = GroupRuleEvaluator.Evaluate(view, options).Alerts;
        await Schedule.AtAsync(SchedulePointStep.AlertTake).ConfigureAwait(false);
        var detail = ConflictDetailOf(group, view);
        return [.. tracker.TakeNewAlerts(alerts, deferPlainConflict ? KeyMoveGateIds.IdentityConflict : null).Select(code => (code, code == KeyMoveGateIds.InstanceStateBeforeKeyMove ? detail : null))];
    }

    private void Publish(string group, GroupTracker tracker, bool changed, IReadOnlyList<(string Code, string? Detail)> raised)
    {
        if (changed)
        {
            ViewChanged?.Invoke(group);
        }

        foreach (var (code, detail) in raised)
        {
            Notify(tracker.Registration.Name, code, detail);
        }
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

    // Reads, off the critical path, whether the source's record is a finished key move, and answers what it found, or null when the read failed or ran out of time. The read is bounded, so a source that stalls holds the loop for one retry interval at most; a failed, timed out or unfinished read leaves the plain conflict. The answer is the caller's to apply.
    private async Task<FormatMoveCheck?> DiagnosePriorStateAsync(GroupTracker tracker, ControlSample sample, CancellationToken cancellationToken)
    {
        using var bound = new CancellationTokenSource(options.RetryInterval, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
        try
        {
            return await InstanceReader.CheckFormatMoveAsync(tracker.Registration.Name, sample.Id, linked.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // Left to the next poll.
            return null;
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
                    Notify(tracker.Registration.Name, "monitor_failed", null);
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
    private void Notify(string group, string code, string? detail)
    {
        try
        {
            if (detail is not null && DetailedAlert is { } detailed)
            {
                detailed(group, code, detail);
                return;
            }

            alert?.Invoke(group, code);
        }
        catch (Exception)
        {
            // Ignored on purpose: the alert callback belongs to the caller and its failure must not stop the loop.
        }
    }
}
