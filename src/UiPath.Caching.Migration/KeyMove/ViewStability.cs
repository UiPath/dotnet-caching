using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How long the advertised membership and freshness of a group has stayed the same, on the leader's monotonic clock: a node that joins or lapses restarts it. With <paramref name="continuous"/> an advert that expired and renewed between two samples restarts it too, though both samples look fresh.</summary>
internal sealed class ViewStability(TimeProvider time, bool continuous = false)
{
    private readonly ConcurrentDictionary<string, Observation> _groups = new(StringComparer.Ordinal);

    public void Reset(string group) => _groups.TryRemove(group, out _);

    public TimeSpan Observe(string group, IEnumerable<NodeAdvert> advertised, TimeSpan advertFresh)
    {
        var adverts = advertised.OrderBy(a => a.Node, StringComparer.Ordinal).ToArray();
        var signature = string.Concat(adverts.Select(a =>
            string.Create(CultureInfo.InvariantCulture, $"{a.Node.Length}:{a.Node}{(a.Age > advertFresh ? 's' : 'f')}")));
        var now = time.GetTimestamp();
        var samples = new Dictionary<string, Sample>(StringComparer.Ordinal);
        foreach (var advert in adverts)
        {
            samples[advert.Node] = new Sample(now, advert.Age, advert.PublishedAt);
        }

        var kept = _groups.AddOrUpdate(group, _ => new Observation(signature, now, samples), (_, old) => Same(old, signature, samples, now, advertFresh) ? old with { Samples = samples } : new Observation(signature, now, samples));
        return time.GetElapsedTime(kept.Since, now);
    }

    private bool Same(Observation old, string signature, Dictionary<string, Sample> samples, long now, TimeSpan advertFresh) =>
        old.Signature == signature && (!continuous || !samples.Any(entry => old.Samples.TryGetValue(entry.Key, out var before) && Lapsed(before, entry.Value, now, advertFresh)));

    private bool Lapsed(Sample before, Sample current, long now, TimeSpan advertFresh) =>
        AdvertContinuity.Lapsed(time.GetElapsedTime(before.At, now), before.Age, before.PublishedAt, current.Age, current.PublishedAt, advertFresh);

    private sealed record Observation(string Signature, long Since, Dictionary<string, Sample> Samples);

    private sealed record Sample(long At, TimeSpan Age, long? PublishedAt);
}
