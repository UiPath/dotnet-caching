namespace UiPath.Caching.Migration.KeyMove;

// A durable Src record can establish a newer identity during a Dst outage only while the Dst holds no production data.
internal static partial class GroupRuleEvaluator
{
    private static readonly GroupRules NoStateYet = new(true, ReadRule.Follow, WriteRule.Follow, null, null, false, true, []) { NoMoveRecords = true };

    public static GroupRules EvaluateInstance(GroupView view, KeyMoveStateOptions options)
    {
        var rules = InstanceRules(view, options);
        if (rules.Reads != ReadRule.Follow && rules.Acting is { State: Done })
        {
            rules = rules with { Reads = ReadRule.Follow };
        }

        // A retired group no longer reads the Src, but a reader that cannot serve the move at all is still reported.
        if (view.SrcReadAlert is { } alert && (!view.SrcRetired || alert == KeyMoveGateIds.SrcProbeUnsupported))
        {
            rules = rules with { Alerts = [.. rules.Alerts, alert] };
        }

        return WithManaged(view, rules);
    }

    // A newer identity must be durable on its Src home before a node can adopt it.
    internal static bool SrcFallbackAdopts(ControlSample sample, ActedState? last) =>
        sample is { SrcHome: true, SrcDurable: true, NPop: 0, Conflicting: false, HasWitnessRepairIdentity: false } && (last is null || sample.Ep > last.Ep);

    /// <summary>A fresh, successful read found no state record after the node last knew a terminal state (Off or Done), and the source probe of the same round succeeded and shows no newer epoch, as <see cref="GroupTracker.FollowedState"/> asks: a removed group, which the read confirms for this attempt whatever read produced the identity the node still acts on.</summary>
    internal static bool IsAbsentAfterTerminal(GroupView view, KeyMoveStateOptions options) =>
        view is { Answer: StateAnswer.Absent, DstReadFailed: false, SampleKnown: true, DstSampleFailed: false, SrcReadAlert: null, LastKnown: { } last }
        && !StreamMoveHold.LastsAt(last.State)
        && SourceAllowsRemoval(view, last)
        && !(view.SinceRead > options.StaleAfter(PollInterval(view, options)));

    /// <summary>Whether the latest snapshot itself shows the terminal state the node acts on: a fresh, successful read of that very identity, committed and at a terminal step, with source evidence that is not newer, not another identity, and not in conflict.</summary>
    internal static bool ConfirmsTerminal(GroupView view, ActedState acting, KeyMoveStateOptions options) =>
        view is { Answer: StateAnswer.Present, DstReadFailed: false, SrcReadAlert: null, Conflict: null, State: { } state }
        && state.Durable
        && !StreamMoveHold.LastsAt(state.State)
        && state.Ep == acting.Ep
        && state.Id == acting.Id
        && SourceAllowsRemoval(view, acting)
        && !(view.SinceRead > options.StaleAfter(PollInterval(view, options)));

    /// <summary>Whether the source evidence of the same round is clean enough to call a group removed: no record, or one that does not contradict the last terminal identity (older, or the same identity at a terminal step), and no conflict. A record at a newer epoch, at the same epoch under another identity or step, or in conflict, is a move that may be running.</summary>
    internal static bool SourceAllowsRemoval(GroupView view, ActedState last) =>
        view.Sample is not { } sample
        || (!sample.Conflicting && (sample.Ep < last.Ep || (sample.Ep == last.Ep && sample.Id == last.Id && !StreamMoveHold.LastsAt(sample.State))));

    private static GroupRules InstanceRules(GroupView view, KeyMoveStateOptions options)
    {
        var staleAfter = options.StaleAfter(PollInterval(view, options));
        var unreachable = view.Answer == StateAnswer.Unknown || view.DstReadFailed || view.SinceRead > staleAfter;
        if (!IsRelevant(view))
        {
            // A group that was never listed still has a confirmed absence to report, so the streams held for it are let go; only from a fresh, successful read, never from an earlier answer.
            return !unreachable && IsConfirmedAbsent(view) ? GroupRules.Unaffected with { NoMoveRecords = true } : GroupRules.Unaffected;
        }

        if (unreachable)
        {
            return WhileDstUnreachable(view, staleAfter, options);
        }

        // No state was ever read, the Dst has none, and the Src shows no move or only a finished format move: the group is off.
        return IsConfirmedAbsent(view) ? NoStateYet : EvaluateRules(view, options);
    }

    private static bool IsConfirmedAbsent(GroupView view) =>
        view is { Answer: StateAnswer.Absent, LastKnown: null, SampleKnown: true }
        && (view.Sample is null || (view.SampleIsFinishedFormatMove && view.Sample is { Conflicting: false, Durable: true, State: KeyMoveStates.Done }));

    private static GroupRules WhileDstUnreachable(GroupView view, TimeSpan staleAfter, KeyMoveStateOptions options)
    {
        var last = view.LastKnown;
        if (KeyMoveGateIds.IsIdentityConflict(view.Conflict) || view.Sample is { Conflicting: true })
        {
            var code = view.Conflict == KeyMoveGateIds.InstanceStateBeforeKeyMove ? view.Conflict : KeyMoveGateIds.IdentityConflict;
            return new GroupRules(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, last, null, true, true, [code, KeyMoveGateIds.DstUnreachable]);
        }

        if (!view.SrcRetired && view.Sample is { } sample && (last is null || sample.Ep > last.Ep) &&
            (last is not null || sample.SrcHome || view.SampleKnown))
        {
            return NewerIdentity(view, sample, last, options);
        }

        if (last is not null)
        {
            return KeepLastKnown(last);
        }

        // No state was ever read, and Src shows no newer identity. An empty sample means off; no sample means the node is blind.
        return view.SampleKnown
            ? new GroupRules(true, ReadRule.Follow, WriteRule.Follow, null, null, false, true, [KeyMoveGateIds.DstUnreachable])
            : Unknown(view, staleAfter, options);
    }

    // The Src record shows an identity the node has not acted under.
    private static GroupRules NewerIdentity(GroupView view, ControlSample sample, ActedState? last, KeyMoveStateOptions options)
    {
        if (!sample.SrcHome)
        {
            // Only the Dst records hold it so far: the Src is still at the old identity and its scripts still pass.
            return last is null ? new GroupRules(true, ReadRule.Follow, WriteRule.Follow, null, null, false, true, [KeyMoveGateIds.DstUnreachable]) : KeepLastKnown(last);
        }

        if (!sample.SrcDurable)
        {
            var left = options.TransitionWait - (view.SampleDurZeroFor ?? TimeSpan.Zero);
            return left > TimeSpan.Zero
                ? new GroupRules(true, ReadRule.Follow, WriteRule.WaitThenFailClosed, last, left, false, true, [KeyMoveGateIds.DstUnreachable])
                : new GroupRules(true, ReadRule.Follow, WriteRule.FailClosed, last, null, false, true, [KeyMoveGateIds.DstUnreachable]);
        }

        if (SrcFallbackAdopts(sample, last))
        {
            return new GroupRules(true, ReadRule.Follow, WriteRule.Follow, new ActedState(sample.State, sample.Direction, sample.Ep, sample.Id, 0, false), null, false, true, [KeyMoveGateIds.DstUnreachable]);
        }

        return new GroupRules(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, last, null, false, true, [KeyMoveGateIds.DstUnreachable]);
    }

    // Nothing newer is known. A group whose data is still on the Src keeps the rules of its last known state.
    private static GroupRules KeepLastKnown(ActedState last) => last.NPop == 0
        ? new GroupRules(true, ReadRule.Follow, WriteRule.Follow, last, null, false, true, [KeyMoveGateIds.DstUnreachable])
        : new GroupRules(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, last, null, true, true, [KeyMoveGateIds.DstUnreachable]);
}
