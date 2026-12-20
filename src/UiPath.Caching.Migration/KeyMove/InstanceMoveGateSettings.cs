namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Foreign source key listing, allowed keys and capacity margin settings.</summary>
/// <param name="AllowedForeignSourceKeyCount">The exact number of foreign source keys inside the source's connector prefix, after the allowed keys, that the start accepts.</param>
/// <param name="AllowedForeignSourceKeyListingSha256">The SHA-256 of that listing; required with a positive count.</param>
/// <param name="ForeignSourceKeyListingMaxBytes">The largest foreign key listing the source inventory keeps.</param>
/// <param name="CapacityGrowthFactor">The growth the capacity gate assumes.</param>
/// <param name="CapacityReserveBytes">The memory the capacity gate keeps in reserve.</param>
/// <param name="AllowedSourceKeys">Exact keys, without the source's connector prefix, that the source inventory leaves out. The start refuses a key a cache could own or scan, or a library record.</param>
/// <param name="AllowedDestinationKeys">Exact keys, without the destination's connector prefix, that the empty destination check leaves out, under the same refusals.</param>
internal sealed record InstanceMoveGateSettings(
    long AllowedForeignSourceKeyCount = 0,
    string? AllowedForeignSourceKeyListingSha256 = null,
    long ForeignSourceKeyListingMaxBytes = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes,
    decimal CapacityGrowthFactor = InstanceMoveGateSettings.DefaultCapacityGrowthFactor,
    long CapacityReserveBytes = InstanceMoveGateSettings.DefaultCapacityReserveBytes,
    IReadOnlyList<string>? AllowedSourceKeys = null,
    IReadOnlyList<string>? AllowedDestinationKeys = null)
{
    public const decimal DefaultCapacityGrowthFactor = 1.25m;
    public const long DefaultCapacityReserveBytes = 64 * 1024 * 1024;

    /// <summary>Literal prefixes of key names, without either side's connector prefix, that both inventories leave out, from the application's library caches.</summary>
    public IReadOnlyList<string>? AllowedKeyPrefixes { get; init; }

    public bool CapacityIsValid => CapacityGrowthFactor >= 1 && CapacityReserveBytes >= 0;

    public bool ForeignSourceListingIsValid => ForeignSourceKeyListingMaxBytes >= 0 && AllowedForeignSourceKeyCount >= 0 &&
        (AllowedForeignSourceKeyCount == 0 ? AllowedForeignSourceKeyListingSha256 is null : IsSha256(AllowedForeignSourceKeyListingSha256)) &&
        KeysAreValid(AllowedSourceKeys) && KeysAreValid(AllowedDestinationKeys);

    public bool MatchesForeignSourceKeys(InstanceInventory inventory) => ForeignSourceListingIsValid && inventory.ForeignSourceKeysCollected && inventory.ForeignSourceKeys.Count == AllowedForeignSourceKeyCount &&
        (AllowedForeignSourceKeyCount == 0 || string.Equals(AllowedForeignSourceKeyListingSha256, inventory.ForeignSourceKeyListingSha256, StringComparison.OrdinalIgnoreCase));

    // An empty entry would name no key, and a mistyped one is better refused than ignored.
    private static bool KeysAreValid(IReadOnlyList<string>? keys) => keys is null || keys.All(key => !string.IsNullOrWhiteSpace(key));

    private static bool IsSha256(string? text) => text is { Length: 64 } && text.All(ClaimGrammar.IsHex);
}
