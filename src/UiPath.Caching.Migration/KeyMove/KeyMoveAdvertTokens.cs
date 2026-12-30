using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed class KeyMoveAdvertTokens(
    IReadOnlyList<GroupRegistration> groups,
    Func<string, IReadOnlyList<string>> caches,
    StageFlagPoller flags,
    IAckedIdentitySource acks,
    EpochGate gate,
    GroupStateMonitor monitor,
    Func<string, long?>? recycled = null,
    IReadOnlyList<(string CacheId, string Version)>? versions = null,
    Func<string, IReadOnlyList<string>>? sourceless = null,
    Func<string, IReadOnlyList<string>>? newSideSets = null,
    string? factoryCachePrefixId = null,
    string? leftoverCaps = null,
    bool simpleEvidence = false)
{
    private readonly ConcurrentDictionary<string, bool> _retired = new(StringComparer.Ordinal);

    public void AddTo(List<string> tokens, Func<string, bool>? formatSettled = null)
    {
        tokens.Add(NodeAdvert.Km);
        tokens.Add(NodeAdvert.Binding);
        tokens.Add(NodeAdvert.ReleaseFloor);
        tokens.Add(NodeAdvert.InstanceClaim);
        tokens.Add(NodeAdvert.InstanceListensBoth);
        tokens.Add(NodeAdvert.SendsRefillAndKeptHashWrites);
        if (simpleEvidence)
        {
            tokens.Add(NodeAdvert.SimpleEvidence);
        }

        if (leftoverCaps is not null)
        {
            tokens.Add(NodeAdvert.LeftoverCapsPrefix + leftoverCaps);
        }

        foreach (var (cacheId, version) in versions ?? [])
        {
            tokens.Add(NodeAdvert.VersionToken(cacheId, version));
        }

        foreach (var group in groups)
        {
            AddGroup(tokens, group, formatSettled);
        }

        if (monitor.SnapshotAge() is { } age)
        {
            tokens.Add(NodeAdvert.Snapshot(age));
        }
    }

    private void AddGroup(List<string> tokens, GroupRegistration group, Func<string, bool>? formatSettled)
    {
        var rules = monitor.RulesFor(group.Name);
        if (group.Listed)
        {
            tokens.Add($"kmg={group.Name}");
        }

        if (!group.Listed && !group.Flagged && !rules.Relevant)
        {
            return;
        }

        var registered = caches(group.Name);
        if (registered.Count > 0)
        {
            tokens.Add(NodeAdvert.InPlaceReaders(group.Name));
        }

        if (formatSettled?.Invoke(group.Name) == true)
        {
            tokens.Add(NodeAdvert.FormatSettled(group.Name));
        }

        IEnumerable<string> listed = group.InstanceMove && factoryCachePrefixId is not null ? [.. registered, factoryCachePrefixId] : registered;
        tokens.Add($"ca={group.Name}:{string.Join(',', listed.Order(StringComparer.Ordinal))}");
        if (sourceless?.Invoke(group.Name) is { Count: > 0 } withoutSource)
        {
            tokens.Add(NodeAdvert.Sourceless(group.Name, withoutSource));
        }

        if (newSideSets?.Invoke(group.Name) is { Count: > 0 } sets)
        {
            tokens.Add(NodeAdvert.NewSideSets(group.Name, sets));
        }

        if (flags.ViewOf(group.Name) is { } view)
        {
            tokens.Add(NodeAdvert.Flag(group.Name, view));
        }

        var acked = acks.AckedFor(group.Name);
        tokens.Add(acked is null && group.InstanceMove && acks.KnowsNoState(group.Name) ? NodeAdvert.NoState(group.Name) : NodeAdvert.Identity(group.Name, acked));
        if (monitor.AwaitedBy(group.Name) is { } pending && gate.SettledBefore(group.Name, pending.Id))
        {
            tokens.Add(NodeAdvert.AwaitsCommit(group.Name, pending));
        }

        AddLastDurable(tokens, group.Name, acked?.Ep ?? 0);
        tokens.Add($"pi={group.Name}:{gate.PromotionUnits(group.Name)}");
        if (Retired(group.Name))
        {
            tokens.Add(NodeAdvert.SourceRetired(group.Name));
        }

        if (recycled?.Invoke(group.Name) is { } ep)
        {
            tokens.Add($"rc={group.Name}:{ep}");
        }
    }

    // A state that was rolled back takes the acknowledgement away, and a rebuild still has to know how far this node went.
    private void AddLastDurable(List<string> tokens, string group, long acked)
    {
        if (monitor.LastDurable(group) is { } last && last.Ep > acked)
        {
            tokens.Add(NodeAdvert.LastDurable(group, last.Ep));
        }
    }

    // Once shown, sx stays. A promotion unit, or any unit admitted under an older identity, may still use the source, so it holds the token back.
    private bool Retired(string group)
    {
        if (_retired.ContainsKey(group))
        {
            return true;
        }

        if (!monitor.SrcRetired(group) || monitor.CurrentState(group) is not { } done ||
            gate.PromotionUnits(group) > 0 || gate.UnitsOutside(group, done.Ep, done.Id) > 0)
        {
            return false;
        }

        _retired[group] = true;
        return true;
    }
}
