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

    /// <summary>Literal prefixes of key names, without either side's connector prefix, that both inventories leave out, from the application's factory caches.</summary>
    public IReadOnlyList<string>? AllowedKeyPrefixes { get; init; }

    /// <summary>The most distinct leftover in-place keys of the moved caches the start leaves on the source; zero tolerates none.</summary>
    public long MaxInPlaceKeys { get; init; }

    /// <summary>The same cap as a percent, from 0 to 100, of the owned data keys the source inventory counts; zero tolerates none. When both caps are set the larger one applies.</summary>
    public decimal MaxInPlacePercent { get; init; }

    /// <summary>The most distinct unclaimed keys under the data affix the start leaves on the source; zero tolerates none.</summary>
    public long MaxUnclaimedKeys { get; init; }

    /// <summary>The same cap as a percent, from 0 to 100, of the owned data keys the source inventory counts; zero tolerates none. When both caps are set the larger one applies.</summary>
    public decimal MaxUnclaimedPercent { get; init; }

    /// <summary>Whether the start accepts a key on the source, outside the data affix, that no cache claims and no scan of the move can select, and leaves it there.</summary>
    public bool AcceptForeignKeys { get; init; }

    /// <summary>The most distinct accepted foreign keys the start leaves on the source; unset means no limit.</summary>
    public long? MaxForeignKeys { get; init; }

    /// <summary>Whether a leftover is tolerated only with an expiry. A leftover without one then blocks the start, whatever the caps say, because after a rollback to a build that reads in-place names it would serve its old value until a write replaced it.</summary>
    public bool RequireExpiry { get; init; } = true;

    /// <summary>Whether the start report names the first tolerated keys. Key names may hold personal data, so they are never logged by default.</summary>
    public bool LogKeyNames { get; init; }

    /// <summary>Whether in-place leftovers are tolerated at all: either cap is above zero. A percent cap that falls to zero because the data has drained is still enabled, so the close never refuses what the start tolerated.</summary>
    public bool InPlaceEnabled => MaxInPlaceKeys > 0 || MaxInPlacePercent > 0;

    /// <summary>Whether unclaimed leftovers are tolerated at all: either of their caps is above zero.</summary>
    public bool UnclaimedEnabled => MaxUnclaimedKeys > 0 || MaxUnclaimedPercent > 0;

    /// <summary>Whether a percent cap of either kind needs the distinct owned data keys as its base.</summary>
    public bool NeedsDistinctBase => MaxInPlacePercent > 0 || MaxUnclaimedPercent > 0;

    /// <summary>What a node advertises of its leftover settings, so the leader can see that the fleet agrees on them: the four caps, the expiry rule and, when foreign keys are accepted, their limit, in one token value; null when nothing tolerates a leftover, which is also what a build that knows no leftover caps advertises. The log setting changes no verdict and is left out.</summary>
    public string? AdvertisedLeftoverCaps => InPlaceEnabled || UnclaimedEnabled || AcceptForeignKeys ? LeftoverCapsToken() : null;

    /// <summary>Whether a limit is positive and set only with the acceptance, and the acceptance does not meet an exact approval of the foreign listing.</summary>
    public bool ForeignKeysAreValid => (MaxForeignKeys is null || (AcceptForeignKeys && MaxForeignKeys > 0)) && !(AcceptForeignKeys && AllowedForeignSourceKeyCount > 0);

    public bool LeftoversAreValid => MaxInPlaceKeys >= 0 && MaxInPlacePercent is >= 0 and <= 100 && MaxUnclaimedKeys >= 0 && MaxUnclaimedPercent is >= 0 and <= 100;

    public bool CapacityIsValid => CapacityGrowthFactor >= 1 && CapacityReserveBytes >= 0;

    public bool ForeignSourceListingIsValid => ForeignSourceKeyListingMaxBytes >= 0 && AllowedForeignSourceKeyCount >= 0 &&
        (AllowedForeignSourceKeyCount == 0 ? AllowedForeignSourceKeyListingSha256 is null : IsSha256(AllowedForeignSourceKeyListingSha256)) &&
        KeysAreValid(AllowedSourceKeys) && KeysAreValid(AllowedDestinationKeys);

    /// <summary>The most leftover in-place keys an inventory with <paramref name="movable"/> owned data keys may hold: the larger of the count cap and the percent cap, rounded down.</summary>
    public long InPlaceCap(long movable) => Math.Max(MaxInPlaceKeys, (long)decimal.Floor(movable * MaxInPlacePercent / 100m));

    /// <summary>The most unclaimed keys an inventory with <paramref name="movable"/> owned data keys may hold, by the same rule as <see cref="InPlaceCap"/>.</summary>
    public long UnclaimedCap(long movable) => Math.Max(MaxUnclaimedKeys, (long)decimal.Floor(movable * MaxUnclaimedPercent / 100m));

    public bool MatchesForeignSourceKeys(InstanceInventory inventory) => ForeignSourceListingIsValid && inventory.ForeignSourceKeysCollected && inventory.ForeignSourceKeys.Count == AllowedForeignSourceKeyCount &&
        (AllowedForeignSourceKeyCount == 0 || string.Equals(AllowedForeignSourceKeyListingSha256, inventory.ForeignSourceKeyListingSha256, StringComparison.OrdinalIgnoreCase));

    // The same cap written as 10 or 10.00 is one value.
    private static string Canonical(decimal percent) => (percent / 1.0000000000000000000000000000m).ToString(System.Globalization.CultureInfo.InvariantCulture);

    // An empty entry would name no key, and a mistyped one is better refused than ignored.
    private static bool KeysAreValid(IReadOnlyList<string>? keys) => keys is null || keys.All(key => !string.IsNullOrWhiteSpace(key));

    private static bool IsSha256(string? text) => text is { Length: 64 } && text.All(ClaimGrammar.IsHex);

    private string LeftoverCapsToken()
    {
        var expiry = RequireExpiry ? 1 : 0;
        var caps = string.Create(System.Globalization.CultureInfo.InvariantCulture, $"ik{MaxInPlaceKeys}/ip{Canonical(MaxInPlacePercent)}/uk{MaxUnclaimedKeys}/up{Canonical(MaxUnclaimedPercent)}/rx{expiry}");
        if (!AcceptForeignKeys)
        {
            return caps;
        }

        return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{caps}/fk{MaxForeignKeys?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "*"}");
    }
}
