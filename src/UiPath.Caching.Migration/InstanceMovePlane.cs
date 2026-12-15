using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The plane of a group that moves between two instances, from the state its node adopted: the rules a data path plans with, and the unit it holds in the epoch gate.</summary>
internal sealed class InstanceMovePlane(IInstanceMoveRuntime runtime) : IKeyMovePlane
{
    private static readonly GroupRules Closed = new(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, null, null, false, false, []);

    private volatile Seen? _last;

    // Each side has its own connection, so there is no one connection to give.
    public KeyMoveData? Data => null;

    public GroupRules RulesFor(string group)
    {
        if (runtime.State(group) is not { } state || !(state.Durable || state.State == KeyMoveStates.Off))
        {
            return Closed;
        }

        if (_last is { } last && ReferenceEquals(last.State, state))
        {
            return last.Rules;
        }

        var rules = new GroupRules(true, ReadRule.Follow, WriteRule.Follow, ActedState.From(state), null, false, true, []);
        _last = new Seen(state, rules);
        return rules;
    }

    public bool KeepsSourceFallback(string group, string cacheId) => false;

    public AdmittedUnit? Enter(string group, bool promotion) => runtime.Admit(group)?.Detach();

    public AdmittedUnit EnterIdle(string group) => Enter(group, promotion: false) ?? throw new CacheUnavailableException($"Group '{group}' has no state to admit under.");

    public void Alert(string group, string code, string detail)
    {
        // The drain switch of a set cache raises no alert of its own.
    }

    public IReadOnlyList<string>? VersionsOf(string cacheId) => null;

    private sealed record Seen(StateRecord State, GroupRules Rules);
}
