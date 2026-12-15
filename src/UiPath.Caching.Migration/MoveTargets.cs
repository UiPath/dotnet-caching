using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The mover's targets of each group, filled as the router binds the client of each cache.</summary>
internal sealed class MoveTargets
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, IMoveTarget>> _groups = new(StringComparer.Ordinal);

    /// <summary>The schedule point every target's promotions run under; null keeps the client's.</summary>
    public ISchedulePoint? Schedule { get; init; }

    /// <summary>The live targets of <paramref name="group"/>, which later bindings add to.</summary>
    public IReadOnlyDictionary<string, IMoveTarget> Of(string group) => Group(group);

    /// <summary>Adds the target of one cache, replacing the one a previous library start bound.</summary>
    public void Add(string group, IMoveTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        Group(group)[target.CacheId] = target;
    }

    private ConcurrentDictionary<string, IMoveTarget> Group(string group) =>
        _groups.GetOrAdd(group, static _ => new ConcurrentDictionary<string, IMoveTarget>(StringComparer.Ordinal));
}
