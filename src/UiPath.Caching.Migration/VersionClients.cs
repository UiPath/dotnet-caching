using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>The library clients of the other versions of one cache, each made on its first delete and kept while its version is live.</summary>
internal sealed class VersionClients<TClient>(Func<string, TClient> make) : IDisposable
    where TClient : class
{
    private readonly ConcurrentDictionary<string, TClient> _made = new(StringComparer.Ordinal);
#if NET9_0_OR_GREATER
    private readonly Lock _making = new();
#else
    private readonly object _making = new();
#endif

    public IEnumerable<TClient> All => _made.Values;

    public TClient For(string version)
    {
        if (_made.TryGetValue(version, out var client))
        {
            return client;
        }

        // A client owns a retry worker, so two racing deletes must not make two.
        lock (_making)
        {
            return _made.GetOrAdd(version, make);
        }
    }

    /// <summary>Drops and disposes the client of every version not in <paramref name="live"/>: a version that left the durable set has no key left to delete, and its retry worker stops with it.</summary>
    public void Retain(string[] live)
    {
        lock (_making)
        {
            foreach (var version in _made.Keys)
            {
                if (Array.IndexOf(live, version) < 0 && _made.TryRemove(version, out var dropped))
                {
                    (dropped as IDisposable)?.Dispose();
                }
            }
        }
    }

    public void Dispose()
    {
        foreach (var client in _made.Values)
        {
            (client as IDisposable)?.Dispose();
        }
    }
}
