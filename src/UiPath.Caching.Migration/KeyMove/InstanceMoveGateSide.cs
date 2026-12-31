namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMoveGateSide(
    Func<CancellationToken, Task<ClaimRecord>> ReadClaim,
    Func<string, CancellationToken, Task<StateRecord?>> ReadState,
    Func<long?, GateInventoryRead, CancellationToken, Task<(InstanceInventory Inventory, bool Reused)>> Inventory,
    Func<CancellationToken, Task<InstanceMovePreflight>> ReadPreflight,
    SideCapabilities? Capabilities,
    bool PrimaryOnly,
    TimeProvider TimeProvider)
{
    public ServerGeneration? CapabilityGeneration { get; init; }

    public Func<CancellationToken, Task<ServerGeneration?>>? ReadGeneration { get; init; }

    public Func<string, CancellationToken, Task<InstanceSideView>>? ReadView { get; init; }

    public Func<string, CancellationToken, Task>? ObserveCloseFlags { get; init; }

    // Supplied by the leader from the acknowledged writes on this side.
    public Func<CancellationToken, Task<InstanceWaitProof?>>? ReadWaitProof { get; init; }

    // A probe reading for the start or a later step, asked for whatever the group's caches are.
    public Func<ServerGeneration, CancellationToken, Task<InstanceDurabilityReading?>>? ReadStartWait { get; init; }

    /// <summary>Makes the side's fenced inventory read wait for a scan begun after now.</summary>
    public Action? RenewInventoryFence { get; init; }

    /// <summary>The side's inventory scan in flight, finished or not, for tests.</summary>
    internal Func<Task>? InventoryFlight { get; init; }

    internal Func<ScanSpan?>? InventorySpan { get; init; }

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
        ServerGeneration? capabilityGeneration,
        bool primaryOnly,
        IConnectionMultiplexer preflightAdmin,
        IReadOnlyCollection<string> requiredReceivingStreams,
        Func<CancellationToken, Task<InstanceWaitProof?>>? readWaitProof = null,
        StageDriverOptions? options = null,
        FlagViews? flagHistory = null,
        Action<string>? forgetMembership = null,
        Func<ServerGeneration, CancellationToken, Task<InstanceDurabilityReading?>>? readStartWait = null)
    {
        if (adverts is TwoServerAdverts)
        {
            throw new ArgumentException("The instance gate needs this side's own adverts.", nameof(adverts));
        }

        ArgumentNullException.ThrowIfNull(requiredReceivingStreams);
        options ??= new StageDriverOptions();
        // The caller owns the dedicated preflight connection and reuses it across passes.
        // Keep each side's close confirmation history across the leader's captures.
        var flags = flagHistory ?? new FlagViews(options, inventory.TimeProvider);
        var gateInventory = side == RecordSide.Dst ? inventory.ForDestinationGate(claim.Key.ToString(), requiredReceivingStreams) : inventory;
        return new InstanceMoveGateSide(
            cancellationToken => claim.ReadAsync().WaitAsync(cancellationToken),
            state.ReadAsync,
            (budget, request, cancellationToken) => gateInventory.ReadForGateAsync(generations, side, budget, request, cancellationToken),
            cancellationToken => preflight.CheckInstanceAsync(side, inventory.TimeProvider, cancellationToken, preflightAdmin),
            capabilities,
            primaryOnly,
            inventory.TimeProvider)
        {
            CapabilityGeneration = capabilityGeneration,
            ReadGeneration = cancellationToken => generations.ReadAsync(side, cancellationToken),
            ReadView = ReadViewAsync,
            ObserveCloseFlags = ObserveCloseFlagsAsync,
            ReadWaitProof = readWaitProof,
            ReadStartWait = readStartWait,
            RenewInventoryFence = gateInventory.RenewGateFence,
            InventoryFlight = () => gateInventory.GateInventoryFlight,
            InventorySpan = () => gateInventory.GateInventorySpan,
        };

        async Task<InstanceSideView> ReadViewAsync(string group, CancellationToken cancellationToken)
        {
            // The instance state lives on the destination. The source reader still checks its local peer states.
            var stored = side == RecordSide.Dst ? await state.ReadAsync(group, cancellationToken).ConfigureAwait(false) : null;
            var fleet = await ReadFleetAsync(group, cancellationToken).ConfigureAwait(false);
            return new InstanceSideView(stored, fleet, observeMembership(group, fleet), SampleFlags(group, fleet));
        }

        // A view that could not be read is not one that stayed the same, whatever an earlier pass observed. A read the caller cancelled, as the close samplers are when the inventory ends, is no failed read.
        async Task<IReadOnlyList<NodeAdvert>> ReadFleetAsync(string group, CancellationToken cancellationToken)
        {
            try
            {
                return await adverts.ReadAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                forgetMembership?.Invoke(group);
                throw;
            }
        }

        async Task ObserveCloseFlagsAsync(string group, CancellationToken cancellationToken)
        {
            try
            {
                var fleet = await ReadFleetAsync(group, cancellationToken).ConfigureAwait(false);

                // A node that joins and leaves while the inventory runs is seen here too, so the close never relies on a window it broke.
                observeMembership(group, fleet);
                SampleFlags(group, fleet);
            }
            catch (Exception ex) when (ex is RedisException or RedisCommandException or InvalidOperationException or TimeoutException or IOException)
            {
                // A failed observation cannot carry a confirmation interval forward.
                SampleFlags(group, []);
            }
        }

        FlagVerdict SampleFlags(string group, IReadOnlyList<NodeAdvert> fleet)
        {
            var fresh = fleet.Where(node => node.Age >= TimeSpan.Zero && node.Age <= options.AdvertFresh).ToArray();
            return flags.Sample(group, fresh, stageFlag: 4, confirmLevel: 5, requireContinuousSamples: true);
        }
    }
}
