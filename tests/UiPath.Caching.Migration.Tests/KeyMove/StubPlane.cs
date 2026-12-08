using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

internal sealed class StubPlane(string registeredGroup, EpochGate gate) : IKeyMovePlane
{
    public GroupRules Rules { get; set; } = GroupRules.Unaffected;

    public bool Residue { get; set; } = true;

    public bool RefuseEntry { get; set; }

    public int DataReads { get; private set; }

    public KeyMoveData? Held { get; set; }

    public KeyMoveData? Data
    {
        get
        {
            DataReads++;
            return Held;
        }

        set => Held = value;
    }

    public List<KeyMoveAlert> Alerts { get; } = [];

    public Action<KeyMoveAlert>? Raised { get; set; }

    public Dictionary<string, string[]> Versions { get; } = new(StringComparer.Ordinal);

    public GroupRules RulesFor(string group) => Rules;

    public bool KeepsSourceFallback(string group, string cacheId) => Residue;

    public AdmittedUnit? Enter(string group, bool promotion) => RefuseEntry ? null : gate.Enter(registeredGroup, promotion);

    public AdmittedUnit EnterIdle(string group) => gate.EnterIdle(registeredGroup);

    public void Alert(string group, string code, string detail)
    {
        var alert = new KeyMoveAlert(group, code, detail);
        Alerts.Add(alert);
        Raised?.Invoke(alert);
    }

    public IReadOnlyList<string>? VersionsOf(string cacheId) => Versions.TryGetValue(cacheId, out var versions) ? versions : null;
}
