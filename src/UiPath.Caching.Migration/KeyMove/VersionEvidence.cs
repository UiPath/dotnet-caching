namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One scan's primary version-set read and fresh adverts, with the anchors read between them.</summary>
internal sealed class VersionEvidence(IReadOnlyDictionary<string, VersionEvidence.Cache> caches)
{
    private readonly IReadOnlyDictionary<string, Cache> _caches = caches;

    public Cache? Of(string cacheId) => _caches.TryGetValue(cacheId, out var cache) ? cache : null;

    public bool SameAs(VersionEvidence other) =>
        _caches.Count == other._caches.Count && _caches.All(entry => other.Of(entry.Key) is { } cache && entry.Value.SameAs(cache));

    internal sealed record Cache(string[] Members, Dictionary<string, string> Anchors, HashSet<string> Advertised)
    {
        public bool MissingAnchor { get; } = Members.Concat(Advertised).Any(version => !Anchors.ContainsKey(version));

        public bool IsLive(string version) => Advertised.Contains(version) || Array.BinarySearch(Members, version, StringComparer.Ordinal) >= 0;

        public string? LiveMemberOf(string anchor) =>
            Anchors.Where(entry => entry.Value == anchor && entry.Key != anchor && IsLive(entry.Key)).Select(entry => entry.Key).Min(StringComparer.Ordinal);

        public bool SameAs(Cache other) =>
            Members.AsSpan().SequenceEqual(other.Members) && Advertised.SetEquals(other.Advertised)
            && Anchors.Count == other.Anchors.Count && Anchors.All(entry => other.Anchors.TryGetValue(entry.Key, out var anchor) && anchor == entry.Value);
    }
}
