using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>Lets one leader action per group run on this node: a driver step or a bootstrap, which share the node's lease token.</summary>
internal sealed class GroupGate
{
    private readonly ConcurrentDictionary<string, byte> _busy = new(StringComparer.Ordinal);

    public bool TryEnter(string group) => _busy.TryAdd(group, 0);

    public void Exit(string group) => _busy.TryRemove(group, out _);
}
