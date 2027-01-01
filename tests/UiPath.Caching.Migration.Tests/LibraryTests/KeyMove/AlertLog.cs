using System.Collections;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The alerts of a running node, whose loops raise them on several threads while the test reads them.</summary>
internal sealed class AlertLog : IReadOnlyCollection<KeyMoveAlert>
{
    private readonly Lock _gate = new();
    private readonly List<KeyMoveAlert> _alerts = [];

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _alerts.Count;
            }
        }
    }

    public void Add(KeyMoveAlert alert)
    {
        lock (_gate)
        {
            _alerts.Add(alert);
        }
    }

    public IEnumerator<KeyMoveAlert> GetEnumerator()
    {
        lock (_gate)
        {
            return _alerts.ToList().GetEnumerator();
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
