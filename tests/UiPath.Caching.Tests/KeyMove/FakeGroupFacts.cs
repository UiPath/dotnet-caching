using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

internal sealed class FakeGroupFacts : IGroupFacts, ISourcelessGroups, INewSideSetGroups, IInstanceMoveGroups
{
    public IReadOnlyList<string> Sourceless { get; set; } = [];

    public IReadOnlyList<string> NewSideSets { get; set; } = [];

    public bool OnInstances { get; set; }

    public bool NoOrigin { get; set; }

    public bool Wired { get; set; } = true;

    public bool Claims { get; set; }

    public bool Instance { get; set; }

    public bool AcceptRefill { get; set; }

    public TimeSpan? SourceTtl { get; set; }

    public bool HasNoOrigin(string group, IReadOnlyList<string> cacheIds) => NoOrigin;

    public IReadOnlyList<string> NewSideSetCaches(string group) => NewSideSets;

    public bool SidesOnInstances(string group) => OnInstances;

    public bool TakesClaim(string group) => Claims;

    public bool InstanceMove(string group) => Instance;

    public string ClaimDescriptor(string group) => "rt";

    public TimeSpan? LongestSourceTtl(string group) => SourceTtl;

    public bool AllAcceptRefill(string group, IReadOnlyList<string> cacheIds) => AcceptRefill;

    public bool ClaimWired(string group) => Wired;

    public IReadOnlyList<string> SourcelessCaches(string group) => Sourceless;
}
