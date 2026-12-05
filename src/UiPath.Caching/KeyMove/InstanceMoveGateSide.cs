namespace UiPath.Caching.KeyMove;

internal sealed record InstanceMoveGateSide(
    Func<CancellationToken, Task<ClaimRecord>> ReadClaim,
    Func<string, CancellationToken, Task<StateRecord?>> ReadState,
    Func<long?, bool, CancellationToken, Task<(InstanceInventory Inventory, bool Reused)>> Inventory,
    Func<CancellationToken, Task<InstanceMovePreflight>> ReadPreflight,
    SideCapabilities? Capabilities,
    bool PrimaryOnly,
    TimeProvider TimeProvider)
{
    public ServerGeneration? CapabilityGeneration { get; init; }

    public Func<CancellationToken, Task<ServerGeneration?>>? ReadGeneration { get; init; }

    public Func<string, CancellationToken, Task<InstanceSideView>>? ReadView { get; init; }

    public Func<string, CancellationToken, Task<StateRecord?>>? ReadRawPeerState { get; init; }

    // Supplied by the leader from the acknowledged writes on this side.
    public Func<CancellationToken, Task<InstanceWaitProof?>>? ReadWaitProof { get; init; }

    public static InstanceMoveGateSide FromReaders(
        RecordSide side,
        ClaimStore claim,
        IStateReader state,
        IAdvertSource adverts,
        Func<string, IReadOnlyList<NodeAdvert>, TimeSpan> observeMembership,
        InstanceInventoryReader inventory,
        IGenerationSource generations,
        PreflightChecker preflight,
        SideCapabilities capabilities,
        ServerGeneration capabilityGeneration,
        bool primaryOnly,
        Func<CancellationToken, Task<InstanceWaitProof?>>? readWaitProof = null,
        StageDriverOptions? options = null,
        FlagViews? flagHistory = null)
    {
        if (adverts is TwoServerAdverts)
        {
            throw new ArgumentException("The instance gate needs this side's own adverts.", nameof(adverts));
        }

        options ??= new StageDriverOptions();
        // Keep each side's close confirmation history across the leader's captures.
        var flags = flagHistory ?? new FlagViews(options, inventory.TimeProvider);
        var gateInventory = side == RecordSide.Dst ? inventory.ForDestinationClaim(claim.Key.ToString()) : inventory;
        return new InstanceMoveGateSide(
            cancellationToken => claim.ReadAsync().WaitAsync(cancellationToken),
            state.ReadAsync,
            (budget, refresh, cancellationToken) => gateInventory.ReadForGateAsync(generations, side, budget, refresh, cancellationToken),
            cancellationToken => preflight.CheckInstanceAsync(side, inventory.TimeProvider, cancellationToken),
            capabilities,
            primaryOnly,
            inventory.TimeProvider)
        {
            CapabilityGeneration = capabilityGeneration,
            ReadGeneration = cancellationToken => generations.ReadAsync(side, cancellationToken),
            ReadView = ReadViewAsync,
            ReadRawPeerState = side == RecordSide.Src ? inventory.ReadRawStateAsync : null,
            ReadWaitProof = readWaitProof,
        };

        async Task<InstanceSideView> ReadViewAsync(string group, CancellationToken cancellationToken)
        {
            // The instance state lives on the destination. The source reader still checks its local peer states.
            var stored = side == RecordSide.Dst ? await state.ReadAsync(group, cancellationToken).ConfigureAwait(false) : null;
            var fleet = await adverts.ReadAsync(cancellationToken).ConfigureAwait(false);
            var fresh = fleet.Where(node => node.Age >= TimeSpan.Zero && node.Age <= options.AdvertFresh).ToArray();
            var flag = flags.Sample(group, fresh, stageFlag: 4, confirmLevel: 5);
            return new InstanceSideView(stored, fleet, observeMembership(group, fleet), flag);
        }
    }
}
