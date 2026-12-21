using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Reads the key move leftover settings from <c>KeyMove:Leftovers</c> in the router's section.</summary>
internal static class KeyMoveLeftoverConfiguration
{
    private const string KeyMoveSection = "KeyMove";
    private const string SectionName = "Leftovers";

    /// <summary>The settings under <c>KeyMove:Leftovers</c>, each one that is unset keeping the value of <paramref name="current"/>; a value out of range throws.</summary>
    public static KeyMoveLeftoverSettings Read(IConfigurationSection router, KeyMoveLeftoverSettings current)
    {
        var section = router.GetSection(KeyMoveSection).GetSection(SectionName);
        if (!section.Exists())
        {
            return current;
        }

        var settings = new KeyMoveLeftoverSettings
        {
            MaxStandardKeys = section.GetValue(nameof(KeyMoveLeftoverSettings.MaxStandardKeys), current.MaxStandardKeys),
            MaxStandardPercent = section.GetValue(nameof(KeyMoveLeftoverSettings.MaxStandardPercent), current.MaxStandardPercent),
            RequireExpiry = section.GetValue(nameof(KeyMoveLeftoverSettings.RequireExpiry), current.RequireExpiry),
            LogKeyNames = section.GetValue(nameof(KeyMoveLeftoverSettings.LogKeyNames), current.LogKeyNames),
        };
        if (!settings.IsValid)
        {
            throw new InvalidOperationException($"{section.Path} requires a MaxStandardKeys from 0 to {KeyMoveLeftoverSettings.TrackLimit} and a MaxStandardPercent from 0 to 100.");
        }

        return settings;
    }
}
