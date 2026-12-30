using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The leader puts a copy off whose evidence would run out within the attempt. Nothing was written, so the next attempt needs newer adverts and no newer inventory.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMovePutOffCopyTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const string EvidenceTooOld = "gate_evidence_too_old";
    private const string DestinationScanPending = "instance.destination_empty:inventory_pending";

    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(2);

    [Fact]
    public async Task A_copy_that_was_put_off_starts_on_the_destination_scan_it_already_has()
    {
        var slow = false;
        InstanceMoveFleet? moving = null;
        var settings = new Dictionary<string, string>
        {
            ["Redis:FormatNegotiation:LivenessWindow"] = (3 * Tick).ToString(),
            ["Redis:FormatNegotiation:AdvertiseInterval"] = Tick.ToString(),
        };
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { RouterSettings = settings, StepPause = Tick, OnSource = On });
        moving = fleet;
        await fleet.SetFlagAsync(Copying);
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        slow = true;
        for (var step = 0; step < 20 && !PutOff(); step++)
        {
            fleet.Clock.Advance(Tick);
            await fleet.StepAsync();
        }

        PutOff().Should().BeTrue(fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Preparing);
        slow = false;

        var blocked = new List<string>();
        var state = await fleet.StateAsync();
        for (var step = 0; step < 10 && state.State == KeyMoveStates.Preparing; step++)
        {
            await fleet.StepAsync();
            state = await fleet.StateAsync();
            blocked.Add(state.Field(StateFields.Blocked));
        }

        state.State.Should().Be(KeyMoveStates.Copying, string.Join(" ", blocked));
        blocked.Should().NotContain(reasons => reasons.Contains(DestinationScanPending, StringComparison.Ordinal));

        bool PutOff() => fleet.Alerts.Any(alert => alert.Detail.Contains(EvidenceTooOld, StringComparison.Ordinal));

        // The life of the evidence counts from the read of the claims before it, so a node list that takes a tick to answer leaves less than an attempt needs.
        IDatabase On(IDatabase database) => !slow ? database : InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.HashGetAllAsync) && args is [RedisKey key, CommandFlags flags] && key == InstanceMoveFleet.NodeList
                ? SlowlyAsync(database, key, flags)
                : InterceptingProxy.Proceed);

        async Task<HashEntry[]> SlowlyAsync(IDatabase database, RedisKey key, CommandFlags flags)
        {
            var entries = await database.HashGetAllAsync(key, flags);
            moving!.Clock.Advance(Tick);
            return entries;
        }
    }
}
