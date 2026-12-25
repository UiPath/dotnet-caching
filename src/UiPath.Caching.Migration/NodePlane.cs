using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The plane over a key move node: the rules come from its snapshot monitor through a short memo, so a hot path allocates nothing while the rules do not change.</summary>
internal sealed class NodePlane(KeyMoveNode node, TimeProvider clock, Action<KeyMoveAlert>? alert = null) : IKeyMovePlane
{
    private static readonly TimeSpan MemoLife = TimeSpan.FromMilliseconds(100);

    private readonly RulesMemo _memo = Watched(node.Monitor, new RulesMemo(clock, MemoLife));
    private readonly ConnectionEvents _events = new();
    private readonly Func<string, GroupRules> _read = node.Monitor.RulesFor;
    private KeyMoveDataAccess? _access;

    public KeyMoveData? Data
    {
        get
        {
            if (node.DataAccess is not { } access)
            {
                return null;
            }

            var held = field;
            if (held is not null && ReferenceEquals(_access, access))
            {
                return held;
            }

            _events.Attach(access.Mux);
            var made = new KeyMoveData(access.Db, access.Scripts, access.Names, _events.Count, () => access.Mux.IsConnected);
            _access = access;
            field = made;
            return made;
        }
    }

    public GroupRules RulesFor(string group) => _memo.Get(group, _read);

    public GroupRules LiveRulesFor(string group) => node.Monitor.RulesFor(group);

    /// <summary>Reads the group's state now and drops the memo, so the next call follows what was just written.</summary>
    public async Task RefreshAsync(string group, CancellationToken cancellationToken)
    {
        await node.Monitor.RefreshAsync(group, cancellationToken).ConfigureAwait(false);
        _memo.Forget(group);
    }

    // The gate takes the identity the read found, as the ack tick would, so a write planned under it is admitted under it.
    public async Task CatchUpAsync(string group, TimeSpan reuse, CancellationToken cancellationToken)
    {
        await node.Monitor.CatchUpAsync(group, reuse, cancellationToken).ConfigureAwait(false);
        if (node.Monitor.RulesFor(group).Acting is { } acting)
        {
            node.Gate.Switch(group, acting.Ep, acting.Id);
        }
    }

    public AdmittedUnit EnterIdle(string group) => node.Gate.EnterIdle(group);

    public bool KeepsSourceFallback(string group, string cacheId) => node.Monitor.CurrentState(group)?.KeepsSourceFallback(cacheId) ?? true;

    public AdmittedUnit? Enter(string group, bool promotion) => node.Gate.Enter(group, promotion);

    public void Alert(string group, string code, string detail) => alert?.Invoke(new KeyMoveAlert(group, code, detail));

    public IReadOnlyList<string>? VersionsOf(string cacheId) => node.Versions.Of(cacheId);

    public bool SharesStandardKeys(string cacheId) => node.Versions.SharesStandardKeys(cacheId);

    public bool CanShareStandardKeys(string cacheId) => node.Versions.CanShareStandardKeys(cacheId);

    public bool CanMoveBack(string group, string cacheId, string standardKey) => node.Setup.KeySpace.IsMovable(group, MoveSide.Standard, cacheId, standardKey, timeToLive: null);

    // Rules held from before a change of the monitor's view are dropped as the view changes.
    private static RulesMemo Watched(GroupStateMonitor monitor, RulesMemo memo)
    {
        monitor.ViewChanged += memo.Forget;
        return memo;
    }
}
