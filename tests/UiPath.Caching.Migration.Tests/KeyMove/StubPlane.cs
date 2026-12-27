using UiPath.Caching.Migration.KeyMove;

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

    public Dictionary<string, string[]> Versions { get; } = [with(StringComparer.Ordinal)];

    public Func<string, bool>? CanShare { get; set; }

    /// <summary>The mover's check of a standard key; without one every key moves back.</summary>
    public Func<string, bool>? MovesBack { get; set; }

    public int CatchUps { get; private set; }

    public Func<Task>? CatchingUp { get; set; }

    /// <summary>The reuse window of the last catch-up.</summary>
    public TimeSpan? Reuse { get; private set; }

    /// <summary>Runs once, right after the next look at the rules.</summary>
    public Action? RulesRead { get; set; }

    public GroupRules RulesFor(string group)
    {
        var rules = Rules;
        if (RulesRead is { } read)
        {
            RulesRead = null;
            read();
        }

        return rules;
    }

    public async Task CatchUpAsync(string group, TimeSpan reuse, CancellationToken cancellationToken)
    {
        CatchUps++;
        Reuse = reuse;
        if (CatchingUp is { } catchingUp)
        {
            await catchingUp();
        }
    }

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

    public bool CanShareStandardKeys(string cacheId) => CanShare?.Invoke(cacheId) == true;

    public bool CanMoveBack(string group, string cacheId, string standardKey) => MovesBack?.Invoke(standardKey) != false;
}
