namespace UiPath.Caching.Migration.KeyMove;

// A durable Src record can establish a newer identity during a Dst outage only while the Dst holds no production data.
internal static partial class GroupRuleEvaluator
{
    private static readonly GroupRules NoStateYet = new(true, ReadRule.Follow, WriteRule.Follow, null, null, false, true, []);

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

    private static GroupRules InstanceRules(GroupView view, KeyMoveStateOptions options)
    {
        if (!IsRelevant(view))
        {
            return GroupRules.Unaffected;
        }

        var staleAfter = options.StaleAfter(PollInterval(view, options));
        var unreachable = view.Answer == StateAnswer.Unknown || view.DstReadFailed || view.SinceRead > staleAfter;
        if (unreachable)
        {
            return WhileDstUnreachable(view, staleAfter, options);
        }

        // No state was ever read, the Dst has none, and the Src shows no move or only a finished format move: the group is off.
        return view is { Answer: StateAnswer.Absent, LastKnown: null, SampleKnown: true } && (view.Sample is null || view.SampleIsFinishedFormatMove) ? NoStateYet : EvaluateRules(view, options);
    }

    private static GroupRules WhileDstUnreachable(GroupView view, TimeSpan staleAfter, KeyMoveStateOptions options)
    {
        var last = view.LastKnown;
        if (view.Conflict == "identity_conflict" || view.Sample is { Conflicting: true })
        {
            return new GroupRules(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, last, null, true, true, ["identity_conflict", KeyMoveGateIds.DstUnreachable]);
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
