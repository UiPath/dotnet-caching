using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Processes of one application on two real servers, each with the mode it picked before it built its container.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MoveModePickFleetTests(TwoServerFixture fixture)
{
    private const int Preparing = 3;
    private const string ProcessName = "k0";
    private const string OldLibrary = "instance.old_library";
    private const string NodeListGate = "start.node_list";
    private const string OwnEntryMissing = "own_entry_missing";

    private static readonly InstanceMoveFleet.FleetOptions Picking = new() { Nodes = 0, Enable = false, PickMode = true };

    private static readonly InstanceMoveFleet.FinishedFormatMove Finished = new() { Managed = true };

    /// <summary>What a process of the key move does on a hash; each must work on after the instance move is enabled.</summary>
    public static TheoryData<string, bool> HashOperations => new()
    {
        { "set", true },
        { "merge", true },
        { "fill", true },
        { "refresh", true },
        { "refresh with options", true },
        { "remove fields", true },
        { "remove", true },
        { "set if", true },
        { "remove if", true },
        { "set", false },
        { "fill", false },
        { "refresh", false },
        { "remove fields", false },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_process_of_each_mode_works_side_by_side_and_holds_the_start_of_the_instance_move_until_the_older_one_left()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished));

        // The pick of this one is the instance move, or its registration would be refused.
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());

        var history = new InstanceMoveHistory();
        await history.SetAsync(process.Cache, "items:a", new Item("v1"), ProcessName, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:a", KeyMoveStates.Off, Ct);
        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v2"), KeyMoveStates.Off, Ct);
        await history.ReadAsync(process.Cache, "items:a", ProcessName, Ct);
        await history.RemoveAsync(process.Cache, "items:a", ProcessName, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:a", KeyMoveStates.Off, Ct);

        await fleet.SetFlagAsync(Preparing);
        await RefusesAsync(fleet, process.ApplyAsync);

        await process.DisposeAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_process_that_has_not_read_the_end_of_the_sweep_writes_on_when_the_instance_move_is_enabled(bool removes)
    {
        // A cache without a source would start only after the sweep.
        var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking with { Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName, source: source)] });
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished with { Swept = false }));
        (await process.Cache.SetAsync("items:a", new Item("v1"), Ct)).Should().BeTrue();

        // At Done a process reads the state once a minute, so for a while the sweep has ended and it does not know.
        await fleet.LeaveFinishedFormatMoveAsync(Finished);
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());

        (removes ? await process.Cache.RemoveAsync("items:a", Ct) : await process.Cache.SetAsync("items:a", new Item("v2"), Ct)).Should().BeTrue();

        ((await fleet.Cache(0).GetAsync("items:a", Ct))?.Name).Should().Be(removes ? null : "v2");
    }

    [Theory]
    [MemberData(nameof(HashOperations))]
    public async Task A_process_of_the_key_move_keeps_every_hash_operation_after_the_instance_move_is_enabled(string operation, bool knowsSweep)
    {
        const string Key = "h1";
        var now = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var fleet = await InstanceMoveFleet.StartAsync(
            fixture,
            Picking with { HashCache = true, HashSource = new FakeHashBackend([], now), Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName, source: new FakeBackend([], now))] });
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished with { Swept = knowsSweep }));
        var cache = process.HashCache;
        if (operation != "fill")
        {
            (await cache.SetAsync(Key, new Dictionary<string, Item?> { ["f"] = new("v1"), ["g"] = new("g1") }, TimeSpan.FromMinutes(5), Ct)).Should().BeTrue();
        }

        await fleet.LeaveFinishedFormatMoveAsync(Finished);
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());
        var life = TimeSpan.FromHours(2);
        switch (operation)
        {
            case "set":
                (await cache.SetAsync(Key, Fields("v2"), Ct)).Should().BeTrue();
                break;
            case "merge":
                (await cache.SetAsync(Key, Fields("v2"), new HashCacheEntryOptions(TimeToLive: life, SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();
                break;
            case "fill":
                await cache.GetOrAddAsync(Key, _ => Task.FromResult<IDictionary<string, Item?>>(Fields("v2")), Ct);
                break;
            case "refresh":
                (await cache.RefreshAsync(Key, life, Ct)).Should().BeTrue();
                break;
            case "refresh with options":
                (await cache.RefreshAsync(Key, new HashCacheEntryOptions(TimeToLive: life), Ct)).Should().BeTrue();
                break;
            case "remove fields":
                (await cache.RemoveFieldsAsync(Key, ["f"], Ct)).Should().BeTrue();
                break;
            case "remove":
                (await cache.RemoveAsync(Key, Ct)).Should().BeTrue();
                break;
            case "set if":
                (await cache.SetFieldsIfFieldEqualsAsync(Key, "f", new Item("v1"), Fields("v2"), Ct)).Should().Be(ConditionalWriteResult.Applied);
                break;
            default:
                (await cache.RemoveIfFieldEqualsAsync(Key, "f", new Item("v1"), Ct)).Should().Be(ConditionalWriteResult.Applied);
                break;
        }

        // A node of the instance move sees the result.
        var stored = await fleet.HashCache(0).GetAsync(Key, Ct);
        var refreshed = operation.StartsWith("refresh", StringComparison.Ordinal);
        stored.TryGetValue("f", out var item);
        (item?.Name).Should().Be(operation.StartsWith("remove", StringComparison.Ordinal) ? null : refreshed ? "v1" : "v2");
        stored.ContainsKey("g").Should().Be(refreshed || operation is "merge" or "remove fields" or "set if");
        if (refreshed)
        {
            (await fleet.HashCache(0).TimeToLiveAsync(Key, Ct)).Should().BeGreaterThan(TimeSpan.FromHours(1));
        }
    }

    [Fact]
    public async Task The_entry_of_a_process_that_is_still_starting_holds_the_start_of_the_instance_move()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var pick = await fleet.PickAsync(ProcessName);
        pick.Mode.Should().Be(MoveMode.KeyMove);
        await fleet.LeaveFinishedFormatMoveAsync(Finished);
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());

        await fleet.SetFlagAsync(Preparing);
        await RefusesAsync(fleet, () => Task.CompletedTask);

        await pick.DisposeAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
    }

    [Fact]
    public async Task The_entry_of_the_router_replaces_the_one_of_its_pick()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished));

        var fields = await fleet.SourceNodesAsync(names => names.Any(name => name.EndsWith(RouterAdvertisement.FieldSuffix, StringComparison.Ordinal)) && !names.Any(IsStarting));

        fields.Should().NotContain(name => IsStarting(name));
    }

    [Fact]
    public async Task A_leader_that_lost_its_own_entry_starts_no_move_until_it_wrote_it_again()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Preparing);
        var refusals = string.Empty;
        for (var i = 0; i < 60 && !refusals.Contains(OwnEntryMissing, StringComparison.Ordinal) && (await fleet.StateAsync()).State == KeyMoveStates.Off; i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.ApplyAsync();
            await fleet.LoseLeaderEntryAsync();
            await fleet.StepLeaderAsync();
            refusals = string.Join(' ', fleet.Alerts.Select(alert => alert.Detail));
        }

        var state = await fleet.StateAsync();
        state.State.Should().Be(KeyMoveStates.Off, fleet.Diagnostics());
        state.HoldAuto.Should().BeEmpty();
        refusals.Should().Contain("start.node_list:src:" + OwnEntryMissing).And.Contain("start.node_list:dst:" + OwnEntryMissing);

        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
    }

    private static Dictionary<string, Item?> Fields(string value) => new() { ["f"] = new Item(value) };

    private static bool IsStarting(string name) => name.EndsWith(RouterAdvertisement.StartingSuffix, StringComparison.Ordinal);

    private static async Task RefusesAsync(InstanceMoveFleet fleet, Func<Task> refresh)
    {
        // Past the stable window of the node list several times, so only what the nodes advertise holds the start. The gate tells of the node list only once its scans have ended.
        var refusals = string.Empty;
        for (var i = 0; i < 60 && (i < 6 || !refusals.Contains(OldLibrary, StringComparison.Ordinal) || !refusals.Contains(NodeListGate, StringComparison.Ordinal)); i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await refresh();
            await fleet.StepAsync();
            refusals = string.Join(' ', fleet.Alerts.Select(alert => alert.Detail));
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off, fleet.Diagnostics());
        refusals.Should().Contain(OldLibrary).And.Contain(NodeListGate);
        (await fleet.StateAsync()).HoldAuto.Should().BeEmpty("a node of the older mode is a normal wait");
    }
}
