namespace UiPath.Caching.KeyMove;

/// <summary>The drained side of a group's set caches when the sides are two instances: the old side is on the source, the new side on the destination, and each gate runs on its own instance.</summary>
/// <param name="source">The gate over the source, reading under the connector prefix.</param>
/// <param name="destination">The gate over the destination.</param>
internal sealed class InstanceSetDrain(SetDrainGate source, SetDrainGate destination) : ISetDrain
{
    public bool Holds(string group) => source.Holds(group) || destination.Holds(group);

    public Task<SetResidue> ResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken) =>
        On(side).ResidueAsync(group, stateId, side, cancellationToken);

    public Task<SetResidue?> LatestResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken, bool hold = false) =>
        On(side).LatestResidueAsync(group, stateId, side, cancellationToken, hold);

    public ScanSpan? Span(string group, string stateId, string side) => On(side).Span(group, stateId, side);

    public Task Flights(string group) => Task.WhenAll(source.Flights(group), destination.Flights(group));

    public bool Unread(string group) => source.Unread(group) || destination.Unread(group);

    public Task<(int Deleted, bool Void)> DiscardAsync(string group, StateRecord state, string side, SetResidue approved) =>
        On(side).DiscardAsync(group, state, side, approved);

    private SetDrainGate On(string side) => side == DrainSides.Old ? source : destination;
}
