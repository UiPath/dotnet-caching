using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>The mover target of each other live version of one cache, made over that version's client and made again when a new client replaces it.</summary>
internal sealed class VersionMovers<TClient>(Func<string, TClient> clientOf, Func<TClient, IMoveTarget> make)
    where TClient : class
{
    private readonly ConcurrentDictionary<string, (TClient Client, IMoveTarget Target)> _made = new(StringComparer.Ordinal);

    public IMoveTarget For(string version)
    {
        var client = clientOf(version);
        if (_made.TryGetValue(version, out var made) && ReferenceEquals(made.Client, client))
        {
            return made.Target;
        }

        // Two racing scans may each make one; either serves, since the target holds no state of its own.
        var target = make(client);
        _made[version] = (client, target);
        return target;
    }
}
