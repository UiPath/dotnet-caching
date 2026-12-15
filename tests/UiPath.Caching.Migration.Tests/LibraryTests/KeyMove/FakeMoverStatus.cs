using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

internal sealed class FakeMoverStatus : IMoverStatus
{
    public DrainReport? Report { get; set; }

    public IReadOnlyDictionary<string, long>? Inventory { get; set; } = new Dictionary<string, long>();

    public List<string> Directions { get; } = [];

    public static DrainReport Drained(long canary = 0, params (string Cache, long Count)[] residue) =>
        new(true, residue.ToDictionary(r => r.Cache, r => r.Count), canary);

    public Task<DrainReport?> DrainAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        Directions.Add(state.Direction);
        return Task.FromResult(Report);
    }

    public Task<IReadOnlyDictionary<string, long>?> ResidueInventoryAsync(string group, StateRecord state, CancellationToken cancellationToken) => Task.FromResult<IReadOnlyDictionary<string, long>?>(Inventory);
}
