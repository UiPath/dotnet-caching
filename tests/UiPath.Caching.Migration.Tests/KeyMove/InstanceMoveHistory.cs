namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Records what the app cache acknowledged and checks every write and read against it; with no fault injected, a refused write, a miss and an older value are all violations.</summary>
internal sealed class InstanceMoveHistory
{
    private readonly Dictionary<string, Item?> _acknowledged = [with(StringComparer.Ordinal)];
    private readonly List<string> _violations = [];

    public IReadOnlyList<string> Violations => _violations;

    /// <summary>Every key written so far, removed ones included.</summary>
    public IReadOnlyCollection<string> Keys => _acknowledged.Keys;

    public async Task SetAsync(ICache<Item> cache, string key, Item value, string at, CancellationToken cancellationToken, TimeSpan? expiration = null)
    {
        if (await (expiration is { } life ? cache.SetAsync(key, value, life, cancellationToken) : cache.SetAsync(key, value, cancellationToken)))
        {
            _acknowledged[key] = value;
        }
        else
        {
            _violations.Add($"{at}: the write of {key} was not acknowledged");
        }
    }

    public async Task RemoveAsync(ICache<Item> cache, string key, string at, CancellationToken cancellationToken)
    {
        if (await cache.RemoveAsync(key, cancellationToken))
        {
            _acknowledged[key] = null;
        }
        else
        {
            _violations.Add($"{at}: the removal of {key} was not acknowledged");
        }
    }

    public async Task ReadAsync(ICache<Item> cache, string key, string at, CancellationToken cancellationToken)
    {
        var read = await cache.GetAsync(key, cancellationToken);
        var expected = _acknowledged.GetValueOrDefault(key);
        if (!Equals(read, expected))
        {
            _violations.Add($"{at}: {key} read {read?.Name ?? "nothing"}, last acknowledged {expected?.Name ?? "nothing"}");
        }
    }
}
