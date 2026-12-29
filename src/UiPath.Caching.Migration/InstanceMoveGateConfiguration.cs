using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal static class InstanceMoveGateConfiguration
{
    private const string SectionName = "InstanceMove";
    private const string DestinationPubSub = "DestinationPubSub";
    private const string DestinationIsolatedSetting = "DestinationIsolated";
    private const string LeftoversSection = "Leftovers";
    private const string SourceSection = "Source";
    private const string DestinationSection = "Destination";

    public static InstanceMoveGateInput Bind(InstanceMoveGateInput input, IConfigurationSection router) =>
        input with
        {
            Settings = Read(router),
            Broadcast = input.Broadcast with { DestinationPubSubOptIn = input.Broadcast.DestinationPubSubOptIn || DestinationPubSubOptIn(router) },
        };

    /// <summary>The application's opt-in to Pub/Sub invalidation on the destination.</summary>
    public static bool DestinationPubSubOptIn(IConfigurationSection router) => router.GetSection(SectionName).GetValue<bool>(DestinationPubSub);

    /// <summary>The operator's assertion that the destination is isolated from the application, set in the router's section.</summary>
    public static bool DestinationIsolated(IConfigurationSection router) => router.GetSection(SectionName).GetValue<bool>(DestinationIsolatedSetting);

    /// <summary>The replica count of each side over <paramref name="state"/>; an unset one keeps the value the setup holds.</summary>
    public static KeyMoveStateOptions BindReplicas(KeyMoveStateOptions state, IConfigurationSection router)
    {
        var section = router.GetSection(SectionName);
        return state with
        {
            SourceExpectedReplicasPerMaster = RegistrationValidator.ReadSideReplicas(section.GetSection(SourceSection)) ?? state.SourceExpectedReplicasPerMaster,
            DestinationExpectedReplicasPerMaster = RegistrationValidator.ReadSideReplicas(section.GetSection(DestinationSection)) ?? state.DestinationExpectedReplicasPerMaster,
        };
    }

    /// <summary>The memory capacity of each side over <paramref name="driver"/>; an unset one keeps the value the setup holds.</summary>
    public static StageDriverOptions BindCapacity(StageDriverOptions driver, IConfigurationSection router)
    {
        var section = router.GetSection(SectionName);
        return driver with
        {
            SourceMemoryCapacityBytes = RegistrationValidator.ReadSideCapacity(section.GetSection(SourceSection)) ?? driver.SourceMemoryCapacityBytes,
            DestinationMemoryCapacityBytes = RegistrationValidator.ReadSideCapacity(section.GetSection(DestinationSection)) ?? driver.DestinationMemoryCapacityBytes,
        };
    }

    public static InstanceMoveGateSettings Read(IConfigurationSection router)
    {
        var section = router.GetSection(SectionName);
        // Only for their refusals: the key move node binds the counts and the capacities.
        _ = BindReplicas(new KeyMoveStateOptions(), router);
        _ = BindCapacity(new StageDriverOptions(), router);
        var leftovers = section.GetSection(LeftoversSection);
        // An empty value, as from an unfilled template, or a list or an object would read as no limit.
        var limit = leftovers.GetSection(nameof(InstanceMoveGateSettings.MaxForeignKeys));
        if ((limit.Value is { } text && string.IsNullOrWhiteSpace(text)) || limit.GetChildren().Any())
        {
            throw new InvalidOperationException($"{leftovers.Path}: MaxForeignKeys is empty or not a single number; give it a number above zero, or remove it for no limit.");
        }

        var settings = new InstanceMoveGateSettings(
            section.GetValue<long>(nameof(InstanceMoveGateSettings.AllowedForeignSourceKeyCount)),
            section[nameof(InstanceMoveGateSettings.AllowedForeignSourceKeyListingSha256)],
            section.GetValue(nameof(InstanceMoveGateSettings.ForeignSourceKeyListingMaxBytes), InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes),
            section.GetValue(nameof(InstanceMoveGateSettings.CapacityGrowthFactor), InstanceMoveGateSettings.DefaultCapacityGrowthFactor),
            section.GetValue(nameof(InstanceMoveGateSettings.CapacityReserveBytes), InstanceMoveGateSettings.DefaultCapacityReserveBytes),
            Keys(section, nameof(InstanceMoveGateSettings.AllowedSourceKeys)),
            Keys(section, nameof(InstanceMoveGateSettings.AllowedDestinationKeys)))
        {
            MaxInPlaceKeys = leftovers.GetValue<long>(nameof(InstanceMoveGateSettings.MaxInPlaceKeys)),
            MaxInPlacePercent = leftovers.GetValue<decimal>(nameof(InstanceMoveGateSettings.MaxInPlacePercent)),
            MaxUnclaimedKeys = leftovers.GetValue<long>(nameof(InstanceMoveGateSettings.MaxUnclaimedKeys)),
            MaxUnclaimedPercent = leftovers.GetValue<decimal>(nameof(InstanceMoveGateSettings.MaxUnclaimedPercent)),
            AcceptForeignKeys = leftovers.GetValue<bool>(nameof(InstanceMoveGateSettings.AcceptForeignKeys)),
            MaxForeignKeys = leftovers.GetValue<long?>(nameof(InstanceMoveGateSettings.MaxForeignKeys)),
            RequireExpiry = leftovers.GetValue(nameof(InstanceMoveGateSettings.RequireExpiry), true),
            LogKeyNames = leftovers.GetValue<bool>(nameof(InstanceMoveGateSettings.LogKeyNames)),
        };
        if (!settings.ForeignSourceListingIsValid)
        {
            throw new InvalidOperationException($"{section.Path} requires a non-negative ForeignSourceKeyListingMaxBytes, either a positive AllowedForeignSourceKeyCount with a 64-digit AllowedForeignSourceKeyListingSha256 or neither, and no empty entry in AllowedSourceKeys or AllowedDestinationKeys.");
        }

        if (!settings.LeftoversAreValid)
        {
            throw new InvalidOperationException($"{leftovers.Path} requires MaxInPlaceKeys and MaxUnclaimedKeys of zero or more and MaxInPlacePercent and MaxUnclaimedPercent from 0 to 100.");
        }

        if (!settings.ForeignKeysAreValid)
        {
            throw new InvalidOperationException($"{leftovers.Path}: {ForeignKeyRefusal(settings)}");
        }

        if (!settings.CapacityIsValid)
        {
            throw new InvalidOperationException($"{section.Path} requires CapacityGrowthFactor of at least 1 and a non-negative CapacityReserveBytes.");
        }

        return settings;
    }

    // Names only the settings of the combination that was refused.
    private static string ForeignKeyRefusal(InstanceMoveGateSettings settings)
    {
        if (settings.MaxForeignKeys <= 0)
        {
            return "MaxForeignKeys must be above zero; remove it for no limit.";
        }

        return settings.AcceptForeignKeys
            ? "AcceptForeignKeys cannot be combined with a positive AllowedForeignSourceKeyCount; remove the count and its SHA-256, or turn AcceptForeignKeys off."
            : "MaxForeignKeys needs AcceptForeignKeys; set AcceptForeignKeys to true, or remove MaxForeignKeys.";
    }

    // A list setting; an entry with no text reads as empty, which the settings refuse. A single string is no list, and reading it as unset would drop the operator's keys without a word.
    private static string[]? Keys(IConfigurationSection section, string name)
    {
        var setting = section.GetSection(name);
        var children = setting.GetChildren().ToArray();
        // Providers merge, so a scalar from the environment can sit beside indexed entries from a file; neither wins silently.
        if (!string.IsNullOrEmpty(setting.Value))
        {
            throw new InvalidOperationException($"{setting.Path} requires a list of keys, not a single value.");
        }

        return children.Length == 0 ? null : [.. children.Select(child => child.Value ?? string.Empty)];
    }
}
