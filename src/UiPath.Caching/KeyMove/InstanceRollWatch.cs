namespace UiPath.Caching.KeyMove;

/// <summary>Counts the distinct keys seen rolled on each instance, per group, so a mover pass can tell a new rollback from a key that is still waiting for its repair.</summary>
/// <remarks>Pass <see cref="Report"/> as the roll report of <see cref="InstanceWitness"/>. A key reported again adds nothing until the set is reset.</remarks>
internal sealed class InstanceRollWatch
{
    /// <summary>The most keys kept; past it the set starts empty again, so the next reports count as new and restart a pass once more.</summary>
    internal const int MaxKeys = 65_536;

    private readonly Lock _gate = new();
    private readonly HashSet<(string Group, string Logical, RecordSide Side)> _seen = [];
    private readonly Dictionary<(string Group, RecordSide Side), long> _counts = [];

    public void Report(string group, string logical, RecordSide side)
    {
        lock (_gate)
        {
            if (_seen.Count >= MaxKeys)
            {
                _seen.Clear();
            }

            if (_seen.Add((group, logical, side)))
            {
                _counts[(group, side)] = _counts.GetValueOrDefault((group, side)) + 1;
            }
        }
    }

    /// <summary>How many distinct rolled keys of the group were reported on the side; it only grows.</summary>
    public long Count(string group, RecordSide side)
    {
        lock (_gate)
        {
            return _counts.GetValueOrDefault((group, side));
        }
    }
}
