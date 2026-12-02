using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>One union delete's plain standard-key deletes in Done, shared by its concurrently running versions.</summary>
internal sealed class StandardDeleteSet
{
    private readonly ConcurrentDictionary<(string Key, string Identity), byte> _commands = new();

    public bool Include(string key, string identity, ref Reservation reservation)
    {
        var target = (key, identity);
        if (reservation.Target != target)
        {
            reservation = new Reservation(target, _commands.TryAdd(target, 0));
        }

        return reservation.Included;
    }

    internal readonly record struct Reservation((string Key, string Identity) Target, bool Included);
}
