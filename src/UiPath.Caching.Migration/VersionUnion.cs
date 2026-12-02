namespace UiPath.Caching.Migration;

/// <summary>The versions a delete of a versioned cache reaches besides the node's own: the previous version and the durable set of its group.</summary>
/// <remarks>Read on every delete: while the durable set does not change, the same array comes back and nothing is allocated.</remarks>
internal sealed class VersionUnion
{
    private readonly string _own;
    private readonly string? _previous;
    private volatile Func<IReadOnlyList<string>?>? _durable;
    private volatile Func<bool>? _sharesStandardKeys;
    private volatile Memo _memo;

    public VersionUnion(string own, string? previous)
    {
        _own = own;
        _previous = previous;
        _memo = new Memo(null, previous is null ? [] : [previous]);
    }

    /// <summary>Every version but the own one. The previous version is live until a read of the durable set shows it pruned; then come the members of the set in their order.</summary>
    public string[] Others
    {
        get
        {
            var durable = _durable?.Invoke();
            var memo = _memo;
            if (ReferenceEquals(memo.Durable, durable))
            {
                return memo.Others;
            }

            var others = new List<string>(durable?.Count ?? 1);
            if (_previous is not null && (durable is null || Holds(durable, _previous)))
            {
                others.Add(_previous);
            }

            // An indexed loop: a recompute on the delete path allocates nothing beyond the result.
            if (durable is not null)
            {
                for (var i = 0; i < durable.Count; i++)
                {
                    var version = durable[i];
                    if (version != _own && !others.Contains(version))
                    {
                        others.Add(version);
                    }
                }
            }

            memo = new Memo(durable, [.. others]);
            _memo = memo;
            Changed?.Invoke(memo.Others);
            return memo.Others;
        }
    }

    /// <summary>Told of the new union each time a read of the durable set changes it.</summary>
    public Action<string[]>? Changed { get; set; }

    public bool SharesStandardKeys => _sharesStandardKeys?.Invoke() == true;

    /// <summary>Takes the durable set of the cache's group into the union from now on; null from it means the set was not read yet.</summary>
    public void Attach(Func<IReadOnlyList<string>?> durable, Func<bool>? sharesStandardKeys = null)
    {
        _sharesStandardKeys = sharesStandardKeys;
        _durable = durable;
    }

    private static bool Holds(IReadOnlyList<string> versions, string version)
    {
        for (var i = 0; i < versions.Count; i++)
        {
            if (versions[i] == version)
            {
                return true;
            }
        }

        return false;
    }

    private sealed record Memo(IReadOnlyList<string>? Durable, string[] Others);
}
