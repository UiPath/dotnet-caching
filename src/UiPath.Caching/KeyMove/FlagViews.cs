using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>The leader's reading of the <c>fl</c> views on its monotonic clock: how long a view stayed below the stage and how long every view stayed at a level.</summary>
internal sealed class FlagViews(StageDriverOptions options, TimeProvider time)
{
    private readonly ConcurrentDictionary<string, GroupSamples> _groups = new(StringComparer.Ordinal);

    /// <param name="stageFlag">The flag value the current state stands for: 2 for off, 3 for preparing to copying, 4 for copied, 5 for done.</param>
    /// <param name="confirmLevel">The level whose continuous agreement is measured (the CloseConfirm level), or null.</param>
    public FlagVerdict Sample(string group, IReadOnlyList<NodeAdvert> fresh, int stageFlag, int? confirmLevel = null, bool requireContinuousSamples = false)
    {
        var samples = _groups.GetOrAdd(group, _ => new GroupSamples());
        lock (samples)
        {
            var now = time.GetTimestamp();
            if (samples.StageFlag != stageFlag)
            {
                samples.Nodes.Clear();
                samples.StageFlag = stageFlag;
            }

            var seen = fresh.Select(advert => advert.Node).ToHashSet(StringComparer.Ordinal);
            foreach (var gone in samples.Nodes.Keys.Where(n => !seen.Contains(n)).ToArray())
            {
                samples.Nodes.Remove(gone);
            }

            AdvanceNodes(group, samples, fresh, stageFlag, confirmLevel, requireContinuousSamples, now);

            var known = samples.Nodes.Values.Where(sample => sample.View is not null).Select(sample => sample.View!.Value).ToArray();
            var lowered = Lowered(samples, stageFlag, now);
            var confirmed = Confirmed(samples, confirmLevel, now);
            return new FlagVerdict(fresh.Count, known.Length != fresh.Count, known.Length == 0 ? null : known.Min(), lowered, confirmed);
        }
    }

    private static NodeSample Advance(NodeSample? previous, NodeAdvert advert, string group, int stageFlag, int? confirmLevel, long now)
    {
        var view = advert.FlagOf(group);
        var below = view is { } v && v < stageFlag;
        var belowSince = below ? previous?.BelowSince ?? now : (long?)null;
        var valueSince = previous is not null && previous.View == view ? previous.ValueSince : now;
        long? levelSince = confirmLevel is { } level && view >= level ? previous?.LevelSince ?? now : null;
        return new NodeSample(view, belowSince, valueSince, levelSince, now, advert.Age, advert.PublishedAt);
    }

    private void AdvanceNodes(string group, GroupSamples samples, IReadOnlyList<NodeAdvert> fresh, int stageFlag, int? confirmLevel, bool requireContinuousSamples, long now)
    {
        foreach (var advert in fresh)
        {
            var previous = samples.Nodes.GetValueOrDefault(advert.Node);
            if (requireContinuousSamples && previous is not null && Discontinuous(previous, advert, now))
            {
                previous = null;
            }

            samples.Nodes[advert.Node] = Advance(previous, advert, group, stageFlag, confirmLevel, now);
        }
    }

    private bool Discontinuous(NodeSample previous, NodeAdvert advert, long now)
    {
        var elapsed = time.GetElapsedTime(previous.ObservedAt, now);
        if (elapsed > options.AdvertFresh || elapsed - advert.Age > options.AdvertFresh - previous.AdvertAge)
        {
            return true;
        }

        if (previous.PublishedAt is { } before && advert.PublishedAt is { } published)
        {
            return published < before || published - (double)before > options.AdvertFresh.TotalMilliseconds;
        }

        return false;
    }

    // Some node must have stayed below the stage for the hold; the way back goes to the lowest view that persisted for the hold.
    private int? Lowered(GroupSamples samples, int stageFlag, long now)
    {
        var persisted = samples.Nodes.Values
            .Where(s => s.View is { } v && v < stageFlag && s.BelowSince is not null && time.GetElapsedTime(s.BelowSince.Value, now) >= options.FlagLowerHold && time.GetElapsedTime(s.ValueSince, now) >= options.FlagLowerHold)
            .Select(s => s.View!.Value)
            .ToArray();
        return persisted.Length == 0 ? null : persisted.Min();
    }

    // Confirmation is per pod: the least time any fresh pod has shown the level, so a pod that joins restarts it.
    private TimeSpan Confirmed(GroupSamples samples, int? level, long now)
    {
        if (level is null || samples.Nodes.Count == 0 || samples.Nodes.Values.Any(n => n.LevelSince is null))
        {
            return TimeSpan.Zero;
        }

        return samples.Nodes.Values.Min(n => time.GetElapsedTime(n.LevelSince!.Value, now));
    }

    private sealed record NodeSample(int? View, long? BelowSince, long ValueSince, long? LevelSince, long ObservedAt, TimeSpan AdvertAge, long? PublishedAt);

    private sealed class GroupSamples
    {
        public Dictionary<string, NodeSample> Nodes { get; } = new(StringComparer.Ordinal);

        public int StageFlag { get; set; } = -1;
    }
}
