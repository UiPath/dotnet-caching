namespace UiPath.Caching.KeyMove;

/// <param name="recycled">The <c>ep</c> of the off identity after which the node recycled its data connections, or null.</param>
/// <param name="versions">The version this node writes for each versioned cache, advertised whatever the state of its group.</param>
internal sealed class KeyMoveAdvertTokens(
    IReadOnlyList<GroupRegistration> groups,
    Func<string, IReadOnlyList<string>> caches,
    StageFlagPoller flags,
    IAckedIdentitySource acks,
    EpochGate gate,
    GroupStateMonitor monitor,
    Func<string, long?>? recycled = null,
    IReadOnlyList<(string CacheId, string Version)>? versions = null)
{
    public void AddTo(List<string> tokens, Func<string, bool>? formatSettled = null)
    {
        tokens.Add(NodeAdvert.Km);
        tokens.Add(NodeAdvert.Binding);
        tokens.Add(NodeAdvert.ReleaseFloor);
        foreach (var (cacheId, version) in versions ?? [])
        {
            tokens.Add(NodeAdvert.VersionToken(cacheId, version));
        }

        foreach (var group in groups)
        {
            var rules = monitor.RulesFor(group.Name);
            if (group.Listed)
            {
                tokens.Add($"kmg={group.Name}");
            }

            if (!group.Listed && !group.Flagged && !rules.Relevant)
            {
                continue;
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

            tokens.Add($"ca={group.Name}:{string.Join(',', registered.Order(StringComparer.Ordinal))}");
            if (flags.ViewOf(group.Name) is { } view)
            {
                tokens.Add(NodeAdvert.Flag(group.Name, view));
            }

            tokens.Add(NodeAdvert.Identity(group.Name, acks.AckedFor(group.Name)));
            tokens.Add($"pi={group.Name}:{gate.PromotionUnits(group.Name)}");
            if (recycled?.Invoke(group.Name) is { } ep)
            {
                tokens.Add($"rc={group.Name}:{ep}");
            }
        }

        if (monitor.SnapshotAge() is { } age)
        {
            tokens.Add(NodeAdvert.Snapshot(age));
        }
    }
}
