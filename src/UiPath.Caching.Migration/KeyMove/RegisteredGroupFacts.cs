namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The cache traits and claim registration for a key move group.</summary>
internal sealed class RegisteredGroupFacts(
    IReadOnlyList<KeyMoveCache> caches,
    bool claimWired = false,
    IReadOnlyDictionary<string, IReadOnlyList<string>>? sourceless = null,
    IReadOnlyCollection<string>? instanceGroups = null) : IGroupFacts
{
    /// <summary>A NoOrigin cache among the managed ones makes the group enter switching.</summary>
    public bool HasNoOrigin(string group, IReadOnlyList<string> cacheIds) => Managed(group, cacheIds).Any(c => c.NoOrigin);

    public bool TakesClaim(string group) => true;

    public bool ClaimWired(string group) => claimWired;

    public string ClaimDescriptor(string group) => "rt";

    public bool InstanceMove(string group) => SidesOnInstances(group);

    public IReadOnlyList<string> SourcelessCaches(string group) =>
        sourceless is not null && sourceless.TryGetValue(group, out var names) ? names : [];

    public IReadOnlyList<string> NewSideSetCaches(string group) => SidesOnInstances(group)
        ? []
        : [.. caches.Where(c => c.Group == group && c.Kind == KeyMoveKind.Set && c.KeysOnNewSide).Select(c => c.Name).Order(StringComparer.Ordinal)];

    public IReadOnlyList<string> LibraryCaches(string group) =>
        [.. caches.Where(c => c.Group == group && c.Library is not null).Select(c => c.Name).Order(StringComparer.Ordinal)];

    public string LibrarySignature(string group) => KeyMove.LibrarySignature.Of(caches, group);

    public bool SidesOnInstances(string group) => instanceGroups?.Contains(group, StringComparer.Ordinal) == true;

    public TimeSpan? LongestSourceTtl(string group)
    {
        var all = caches.Where(c => c.Group == group).ToArray();
        return all.Length == 0 || all.Any(c => c.MaxSourceTtl is null) ? null : all.Max(c => c.MaxSourceTtl);
    }

    /// <summary>The abandon from done to off needs every managed cache to accept a refill, and at least one.</summary>
    public bool AllAcceptRefill(string group, IReadOnlyList<string> cacheIds) =>
        cacheIds.Count > 0 && cacheIds.All(id => caches.Any(c => c.Group == group && c.Name == id && c.AcceptRefill));

    private IEnumerable<KeyMoveCache> Managed(string group, IReadOnlyList<string> cacheIds) =>
        caches.Where(c => c.Group == group && cacheIds.Contains(c.Name, StringComparer.Ordinal));
}
