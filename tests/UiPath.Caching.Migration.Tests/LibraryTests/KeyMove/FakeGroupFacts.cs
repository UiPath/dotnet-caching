using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

internal sealed class FakeGroupFacts : IGroupFacts
{
    public IReadOnlyList<string> Sourceless { get; set; } = [];

    public IReadOnlyList<string> NewSideSets { get; set; } = [];

    public IReadOnlyList<string> Libraries { get; set; } = [];

    public string? LibrarySigned { get; set; }

    public bool OnInstances { get; set; }

    public bool NoOrigin { get; set; }

    public bool Wired { get; set; } = true;

    public bool Claims { get; set; }

    public bool Instance { get; set; }

    public bool AcceptRefill { get; set; }

    public TimeSpan? SourceTtl { get; set; }

    public bool HasNoOrigin(string group, IReadOnlyList<string> cacheIds) => NoOrigin;

    public IReadOnlyList<string> NewSideSetCaches(string group) => NewSideSets;

    public IReadOnlyList<string> LibraryCaches(string group) => Libraries;

    public string LibrarySignature(string group) => LibrarySigned ?? (Libraries.Count == 0 ? string.Empty : "sig:" + string.Join(",", Libraries));

    public bool SidesOnInstances(string group) => OnInstances;

    public bool TakesClaim(string group) => Claims;

    public bool InstanceMove(string group) => Instance;

    public string ClaimDescriptor(string group) => "rt";

    public TimeSpan? LongestSourceTtl(string group) => SourceTtl;

    public bool AllAcceptRefill(string group, IReadOnlyList<string> cacheIds) => AcceptRefill;

    public bool ClaimWired(string group) => Wired;

    public IReadOnlyList<string> SourcelessCaches(string group) => Sourceless;
}
