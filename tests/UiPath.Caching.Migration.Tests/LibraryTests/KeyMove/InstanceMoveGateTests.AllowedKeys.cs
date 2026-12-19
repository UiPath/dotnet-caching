using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Once a move has started, every inventory leaves out the keys the start stored with it, whatever the leader that reads it is configured to allow.
public sealed partial class InstanceMoveGateTests
{
    private const string StoredSource = "v1:AA";
    private const string StoredDestination = "v1:BB";

    [Fact]
    public async Task The_close_inventory_of_a_started_move_reads_the_stored_keys_and_not_this_leaders_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, _) = CloseCase();
        input = Recording(input with { Start = input.Start with { State = Stored(input.Start.State) } }, requests) with
        {
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10, AllowedSourceKeys: ["from-this-leaders-settings"]),
        };

        await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        requests.Should().NotBeEmpty();
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Fact]
    public async Task The_copy_inventories_of_a_started_move_read_the_stored_keys_on_both_sides()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, target) = CopyCase();
        input = Recording(input with { Start = input.Start with { State = Stored(input.Start.State) } }, requests);

        await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        requests.Select(read => read.Role).Distinct().Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData(null, StoredDestination)]
    [InlineData(StoredSource, null)]
    [InlineData("garbage", StoredDestination)]
    public async Task A_started_move_whose_stored_keys_are_missing_or_unreadable_has_no_inventory(string? source, string? destination)
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, _) = CloseCase();
        var state = input.Start.State;
        state = Stored(state, source, destination);
        input = Recording(input with { Start = input.Start with { State = state } }, requests);

        var failures = await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        requests.Should().BeEmpty("no scan is made that could count or miss a key the start approved");
        failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseInventory && failure.Reason == InstanceMover.AllowedKeysWait);
    }

    [Fact]
    public async Task Before_the_start_the_inventory_still_takes_this_nodes_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var input = Recording(Ready(), requests);

        await CheckAsync(input);

        requests.Should().NotBeEmpty();
        requests.Should().OnlyContain(read => read.Request.Allowed == null);
    }

    [Fact]
    public async Task A_new_leader_recovering_a_pending_start_reads_the_keys_the_start_stored_and_not_its_own_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, pending) = PendingStart(StoredSource, StoredDestination, requests);
        input = input with
        {
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10, AllowedSourceKeys: ["app:newly-allowed"]),
            AllowedKeyRefusal = new GateFailure(KeyMoveGateIds.StartAllowedKey, "src:cache_pattern:app:newly-allowed"),
        };

        var decision = await RecoverAsync(input, pending);

        decision.Failures.Should().NotContain(failure => failure.Gate == KeyMoveGateIds.StartAllowedKey);
        requests.Select(read => read.Role).Distinct().Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData(null, StoredDestination)]
    [InlineData(StoredSource, null)]
    [InlineData("garbage", StoredDestination)]
    public async Task A_new_leader_recovering_a_pending_start_without_readable_stored_keys_fails_closed(string? source, string? destination)
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, pending) = PendingStart(source, destination, requests);

        var decision = await RecoverAsync(input, pending);

        requests.Should().BeEmpty("a start that stored no readable keys has no inventory to approve");
        decision.Approval.Should().BeNull();
        decision.Failures.Should().Contain(failure => failure.Reason == InstanceMover.AllowedKeysWait);
    }

    private static (InstanceMoveGateInput Input, StateRecord Pending) PendingStart(
        string? source, string? destination, List<(RecordSide Role, GateInventoryRead Request)> requests)
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(prior);
        var pending = Stored(ToPending(prior, target), source, destination);
        return (Recording(input with { Start = input.Start with { State = prior } }, requests), pending);
    }
    private static StateRecord Stored(StateRecord state, string? source = StoredSource, string? destination = StoredDestination)
    {
        var values = state.Values!.ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);
        values.Remove(StateFields.AllowedKeysSource);
        values.Remove(StateFields.AllowedKeysDestination);
        if (source is not null)
        {
            values[StateFields.AllowedKeysSource] = source;
        }

        if (destination is not null)
        {
            values[StateFields.AllowedKeysDestination] = destination;
        }

        return state with { Values = values };
    }

    private static InstanceMoveGateInput Recording(InstanceMoveGateInput input, List<(RecordSide Role, GateInventoryRead Request)> requests) => input with
    {
        Source = input.Source with { Inventory = (_, request, token) => Record(RecordSide.Src, request, requests, token) },
        Destination = input.Destination with { Inventory = (_, request, token) => Record(RecordSide.Dst, request, requests, token) },
    };

    private static Task<(InstanceInventory Inventory, bool Reused)> Record(
        RecordSide role, GateInventoryRead request, List<(RecordSide Role, GateInventoryRead Request)> requests, CancellationToken token)
    {
        requests.Add((role, request));
        _ = token;
        return Task.FromResult((Inventory(), false));
    }
}
