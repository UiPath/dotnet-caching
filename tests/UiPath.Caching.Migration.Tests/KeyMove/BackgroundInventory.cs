using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Reads that let a background inventory finish before they are repeated, as the next step would.</summary>
internal static class BackgroundInventory
{
    public static async Task<DrainReport?> DrainSettledAsync(this InventoryMoverStatus status, string group, StateRecord state, CancellationToken cancellationToken)
    {
        var report = await status.DrainAsync(group, state, cancellationToken);
        var flight = status.Flight(group);
        if (!status.Unread(group))
        {
            return report;
        }

        await Task.WhenAny(flight);
        return await status.DrainAsync(group, state, cancellationToken);
    }

    public static async Task<IReadOnlyDictionary<string, long>?> ResidueSettledAsync(this InventoryMoverStatus status, string group, StateRecord state, CancellationToken cancellationToken)
    {
        var residue = await status.ResidueInventoryAsync(group, state, cancellationToken);
        var flight = status.Flight(group);
        if (!status.Unread(group))
        {
            return residue;
        }

        await Task.WhenAny(flight);
        return await status.ResidueInventoryAsync(group, state, cancellationToken);
    }
}
