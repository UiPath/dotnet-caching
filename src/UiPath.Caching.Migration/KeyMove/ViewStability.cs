using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How long the advertised membership and freshness of a group has stayed the same, on the leader's monotonic clock: a node that joins or lapses restarts it.</summary>
internal sealed class ViewStability(TimeProvider time)
{
    private readonly ConcurrentDictionary<string, (string Signature, long Since)> _groups = new(StringComparer.Ordinal);

    public void Reset(string group) => _groups.TryRemove(group, out _);

    public TimeSpan Observe(string group, IEnumerable<NodeAdvert> advertised, TimeSpan advertFresh)
    {
        var signature = string.Concat(advertised.OrderBy(a => a.Node, StringComparer.Ordinal).Select(a =>
            string.Create(CultureInfo.InvariantCulture, $"{a.Node.Length}:{a.Node}{(a.Age > advertFresh ? 's' : 'f')}")));
        var now = time.GetTimestamp();
        var (_, since) = _groups.AddOrUpdate(group, _ => (signature, now), (_, old) => old.Signature == signature ? old : (signature, now));
        return time.GetElapsedTime(since, now);
    }
}
