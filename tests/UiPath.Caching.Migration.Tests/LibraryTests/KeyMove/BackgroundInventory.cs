using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Reads that let a background inventory finish before they are repeated, as the next step would.</summary>
internal static class BackgroundInventory
{
    extension(InventoryMoverStatus status)
    {
        public async Task<DrainReport?> DrainSettledAsync(string group, StateRecord state, CancellationToken cancellationToken)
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

        public async Task<IReadOnlyDictionary<string, long>?> ResidueSettledAsync(string group, StateRecord state, CancellationToken cancellationToken)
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

    extension(KeyMoveNode node)
    {
        /// <summary>Steps the driver, then steps again while an inventory runs, finished unread, or held the last step back, as the next steps would.</summary>
        public async Task<StepOutcome?> StepSettledAsync(string group, CancellationToken cancellationToken)
        {
            var outcome = await node.StepDriverAsync(group, cancellationToken);

            // The scans end before the loop looks, so what it does never depends on how fast the server is.
            await Task.WhenAny(node.InventoryFlights(group));
            for (var step = 0; step < 4 && node.InventoryFlights(group) is var flights && (!flights.IsCompleted || node.InventoryUnread(group) || node.InventoryWaited(group)); step++)
            {
                await Task.WhenAny(flights);
                outcome = await node.StepDriverAsync(group, cancellationToken);
            }

            return outcome;
        }
    }

    /// <summary>Repeats a gate decision while it waits on its inventory scans, after they finish, as the next steps would; a gate that never settles fails on its pending failure.</summary>
    public static async Task<T> GateSettledAsync<T>(Func<Task<T>> decide, Func<T, IReadOnlyList<GateFailure>> failures, params Func<Task>[] flights)
    {
        var decision = await decide();
        for (var step = 0; step < 3 && failures(decision).Any(failure => failure.Reason == InstanceInventoryCache.Pending); step++)
        {
            await Task.WhenAll(flights.Select(flight => Task.WhenAny(flight())));
            decision = await decide();
        }

        return decision;
    }

    public static async Task<T> ReadSettledAsync<T>(Func<Task<T>> read, Func<Task> flight)
    {
        try
        {
            return await read();
        }
        catch (InstanceEvidenceException ex) when (ex.Message == InstanceInventoryCache.Pending)
        {
            await Task.WhenAny(flight());
            return await read();
        }
    }
}
