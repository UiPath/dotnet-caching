using Microsoft.Extensions.Configuration;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

internal static class InstanceMoveGateConfiguration
{
    private const string SectionName = "InstanceMove";
    private const string DestinationPubSub = "DestinationPubSub";

    /// <remarks><c>DestinationPubSub</c> is the application's opt-in to Pub/Sub invalidation on the destination when the source runs Streams.</remarks>
    public static InstanceMoveGateInput Bind(InstanceMoveGateInput input, IConfigurationSection router) =>
        input with
        {
            Settings = Read(router),
            Broadcast = input.Broadcast with { DestinationPubSubOptIn = input.Broadcast.DestinationPubSubOptIn || DestinationPubSubOptIn(router) },
        };

    /// <summary>The application's opt-in to Pub/Sub invalidation on the destination.</summary>
    public static bool DestinationPubSubOptIn(IConfigurationSection router) => router.GetSection(SectionName).GetValue<bool>(DestinationPubSub);

    public static InstanceMoveGateSettings Read(IConfigurationSection router)
    {
        var section = router.GetSection(SectionName);
        var settings = new InstanceMoveGateSettings(
            section.GetValue<long>(nameof(InstanceMoveGateSettings.AllowedForeignSourceKeyCount)),
            section[nameof(InstanceMoveGateSettings.AllowedForeignSourceKeyListingSha256)],
            section.GetValue(nameof(InstanceMoveGateSettings.ForeignSourceKeyListingMaxBytes), InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes),
            section.GetValue(nameof(InstanceMoveGateSettings.CapacityGrowthFactor), InstanceMoveGateSettings.DefaultCapacityGrowthFactor),
            section.GetValue(nameof(InstanceMoveGateSettings.CapacityReserveBytes), InstanceMoveGateSettings.DefaultCapacityReserveBytes));
        if (!settings.ForeignSourceListingIsValid)
        {
            throw new InvalidOperationException($"{section.Path} requires a non-negative ForeignSourceKeyListingMaxBytes and either a positive AllowedForeignSourceKeyCount with a 64-digit AllowedForeignSourceKeyListingSha256 or neither.");
        }

        if (!settings.CapacityIsValid)
        {
            throw new InvalidOperationException($"{section.Path} requires CapacityGrowthFactor of at least 1 and a non-negative CapacityReserveBytes.");
        }

        return settings;
    }
}
