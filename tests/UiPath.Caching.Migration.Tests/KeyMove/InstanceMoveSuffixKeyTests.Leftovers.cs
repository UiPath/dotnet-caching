using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A tolerated leftover stays on the source through every stage up to Done and through the way back, and no gate fails on it. The fleet runs no sweep driver, so the sweep after Done is not part of these tests.
public sealed partial class InstanceMoveSuffixKeyTests
{
    [Fact]
    public async Task T10_a_hash_in_the_old_shape_with_an_expiry_survives_a_full_move_to_done_on_the_source()
    {
        await using var fleet = await StartAsync(LeftoverSettings(1), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var hash = $"{fleet.SourcePrefix}orders:48:{Suffix}";
        await using (var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!))
        {
            await src.GetDatabase().HashSetAsync(hash, [new HashEntry("role", "admin"), new HashEntry("tenant", "48")]);
            await src.GetDatabase().KeyExpireAsync(hash, TimeSpan.FromHours(1));
        }

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        await using var after = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var source = after.GetDatabase();
        (await source.HashGetAllAsync(hash)).OrderBy(entry => entry.Name.ToString(), StringComparer.Ordinal).Should().Equal(new HashEntry("role", "admin"), new HashEntry("tenant", "48"));
        (await source.KeyTimeToLiveAsync(hash)).Should().NotBeNull("the move never touched the expiry").And.BeGreaterThan(TimeSpan.Zero);
        await using var destination = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        (await destination.GetDatabase().KeyExistsAsync(hash)).Should().BeFalse("the destination never receives a tolerated key");
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty("the drain moved every data key off the source");
        fleet.Alerts.Should().NotContain(alert => alert.Code == GateRefused && TellsOfKeys(alert.Detail), fleet.Diagnostics());
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task T8_the_way_back_to_off_fails_no_gate_on_a_tolerated_leftover_and_leaves_it_untouched(string from)
    {
        await using var fleet = await StartAsync(LeftoverSettings(1), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var old = $"{fleet.SourcePrefix}orders:42:{Suffix}";
        await WriteOldKeysAsync(TimeSpan.FromHours(1), old);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.TakeWhile(step => step.Stage != from).Append(Forward.Single(step => step.Stage == from)))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await SweptBackAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, old)).Should().ContainKey(old).WhoseValue.Should().Be((RedisValue)"old");
        (await RawAsync(TwoServerFixture.Dst!, old)).Should().BeEmpty();
        (await RawAsync(TwoServerFixture.Dst!, DataPattern(fleet))).Should().BeEmpty("the way back drains the destination onto the source again");
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().HaveCount(3);
        fleet.Alerts.Should().NotContain(alert => (alert.Code == GateRefused && TellsOfKeys(alert.Detail)) || alert.Code == "instance_leftovers_grew", fleet.Diagnostics());
    }

    [Fact]
    public async Task A_percent_cap_alone_tolerates_a_leftover_at_the_start_and_the_close_never_fails_on_it_once_the_data_has_drained()
    {
        var settings = new Dictionary<string, string>(StringComparer.Ordinal) { ["InstanceMove:Leftovers:MaxInPlacePercent"] = "50" };
        await using var fleet = await StartAsync(settings, Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var old = $"{fleet.SourcePrefix}orders:42:{Suffix}";
        await WriteOldKeysAsync(TimeSpan.FromHours(1), old);

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, old)).Should().ContainKey(old, "the close left the tolerated key where it was");
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty();
        fleet.Alerts.Should().Contain(alert => alert.Code == "instance_leftovers_tolerated", fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => (alert.Code == GateRefused && TellsOfKeys(alert.Detail)) || alert.Code == "instance_leftovers_grew", fleet.Diagnostics());
    }
    // A refusal while the nodes still agree on their view is no news; one that names the keys of the source is.
    private static bool TellsOfKeys(string detail) => detail.Contains("in_place", StringComparison.Ordinal) || detail.Contains("invalid=", StringComparison.Ordinal) || detail.Contains("foreign_source_keys=", StringComparison.Ordinal);

    // The sweep of the destination after the reverse exit clears its pending field.
    private static async Task SweptBackAsync(InstanceMoveFleet fleet)
    {
        for (var step = 0; step < 10 && (await fleet.StateAsync()) is var state && state.Field(StateFields.DestinationSweepPending) == state.Id; step++)
        {
            await fleet.StepAsync();
        }

        var final = await fleet.StateAsync();
        final.Field(StateFields.DestinationSweepPending).Should().NotBe(final.Id, fleet.Diagnostics());
    }
}
