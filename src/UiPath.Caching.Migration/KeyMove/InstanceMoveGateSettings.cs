namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Foreign source key listing and capacity margin settings.</summary>
internal sealed record InstanceMoveGateSettings(
    long AllowedForeignSourceKeyCount = 0,
    string? AllowedForeignSourceKeyListingSha256 = null,
    long ForeignSourceKeyListingMaxBytes = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes,
    decimal CapacityGrowthFactor = InstanceMoveGateSettings.DefaultCapacityGrowthFactor,
    long CapacityReserveBytes = InstanceMoveGateSettings.DefaultCapacityReserveBytes)
{
    public const decimal DefaultCapacityGrowthFactor = 1.25m;
    public const long DefaultCapacityReserveBytes = 64 * 1024 * 1024;

    public bool CapacityIsValid => CapacityGrowthFactor >= 1 && CapacityReserveBytes >= 0;

    public bool ForeignSourceListingIsValid => ForeignSourceKeyListingMaxBytes >= 0 && AllowedForeignSourceKeyCount >= 0 &&
        (AllowedForeignSourceKeyCount == 0 ? AllowedForeignSourceKeyListingSha256 is null : IsSha256(AllowedForeignSourceKeyListingSha256));

    public bool MatchesForeignSourceKeys(InstanceInventory inventory) => ForeignSourceListingIsValid && inventory.ForeignSourceKeysCollected && inventory.ForeignSourceKeys.Count == AllowedForeignSourceKeyCount &&
        (AllowedForeignSourceKeyCount == 0 || string.Equals(AllowedForeignSourceKeyListingSha256, inventory.ForeignSourceKeyListingSha256, StringComparison.OrdinalIgnoreCase));

    private static bool IsSha256(string? text) => text is { Length: 64 } && text.All(ClaimGrammar.IsHex);
}
