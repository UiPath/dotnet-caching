namespace UiPath.Caching.Config;

internal static class KeyNamespaceConfiguration
{
    internal const string Key = nameof(CacheOptions.KeyNamespace);

    internal const string LegacyKey = "AppShortName";

    /// <exception cref="InvalidOperationException">Both keys are set under <paramref name="section"/> to different values.</exception>
    internal static void ThrowIfKeysDiffer(IConfigurationSection section)
    {
        var current = section[Key];
        var legacy = section[LegacyKey];
        if (current is not null && legacy is not null && !string.Equals(current, legacy, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Configuration section '{section.Path}' sets both '{Key}' ('{current}') and '{LegacyKey}' ('{legacy}') to different values. " +
                $"'{LegacyKey}' is the old name of '{Key}'; keep '{Key}' and delete '{LegacyKey}'.");
        }
    }
}
