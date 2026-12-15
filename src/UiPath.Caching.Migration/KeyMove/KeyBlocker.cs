namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct KeyBlocker(string Cache, string Code)
{
    public KeyMoveAlert ToAlert(string group, string key)
    {
        var cache = Cache;
        return new KeyMoveAlert(group, Code, cache, () => $"Key '{key}' blocks cache '{cache}'.");
    }
}
