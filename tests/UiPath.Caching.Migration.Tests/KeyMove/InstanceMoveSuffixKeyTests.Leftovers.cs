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
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task U_an_unclaimed_key_under_the_data_affix_with_an_expiry_survives_a_full_move_to_done_on_the_source(bool logKeyNames)
    {
        await using var fleet = await StartAsync(UnclaimedSettings(1, logKeyNames: logKeyNames), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        await using var after = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        (await after.GetDatabase().StringGetAsync(orphan)).Should().Be((RedisValue)"orphan", "a tolerated key is never copied, deleted or read");
        (await after.GetDatabase().KeyTimeToLiveAsync(orphan)).Should().NotBeNull("the move never touched the expiry").And.BeGreaterThan(TimeSpan.Zero);
        (await RawAsync(TwoServerFixture.Dst!, orphan)).Should().BeEmpty("the destination never receives a tolerated key");
        (await RawAsync(TwoServerFixture.Dst!, DataPattern(fleet))).Should().HaveCount(3);
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty("the drain moved every data key off the source");
        fleet.Alerts.Should().Contain(alert => alert.Code == "instance_leftovers_tolerated" && alert.Detail.Contains("unclaimed=1/1,unclaimed_no_ttl=0,", StringComparison.Ordinal), fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => alert.Code == "instance_leftovers_grew" || (alert.Code == GateRefused && TellsOfKeys(alert.Detail)), fleet.Diagnostics());
        fleet.Alerts.Any(alert => alert.Detail.Contains(orphan, StringComparison.Ordinal)).Should().Be(logKeyNames, "the names are logged only when asked for");
    }

    [Fact]
    public async Task U_an_unclaimed_key_stops_the_start_when_no_cap_tolerates_it()
    {
        await using var fleet = await StartAsync(LeftoverSettings(1), Suffix);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("source_inventory", StringComparison.Ordinal)));

        // An in-place cap tolerates no unclaimed key, so the start is refused on the invalid key.
        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && InvalidSourceKeys().IsMatch(alert.Detail), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, orphan)).Should().ContainKey(orphan);
    }

    [Fact]
    public async Task U_more_unclaimed_keys_than_the_cap_stop_the_start_with_their_own_reason()
    {
        await using var fleet = await StartAsync(UnclaimedSettings(1), Suffix);
        var orphans = new[] { Orphan(fleet, 42), Orphan(fleet, 43) };
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphans);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("unclaimed_over_cap", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("unclaimed_over_cap:", StringComparison.Ordinal) && alert.Detail.Contains("unclaimed=2/1,", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orphan:*")).Should().ContainKeys(orphans);
    }

    [Fact]
    public async Task U_an_unclaimed_key_without_an_expiry_stops_the_start_within_the_cap()
    {
        await using var fleet = await StartAsync(UnclaimedSettings(1), Suffix);
        await WriteUnclaimedAsync(null, Orphan(fleet, 42));

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("unclaimed_no_ttl=1", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("unclaimed_no_ttl=1", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task U_the_way_back_to_off_fails_no_gate_on_a_tolerated_unclaimed_key_and_leaves_it_untouched(string from)
    {
        await using var fleet = await StartAsync(UnclaimedSettings(1), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);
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
        (await RawAsync(TwoServerFixture.Src!, orphan)).Should().ContainKey(orphan).WhoseValue.Should().Be((RedisValue)"orphan");
        (await RawAsync(TwoServerFixture.Dst!, orphan)).Should().BeEmpty();
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().HaveCount(3);
        fleet.Alerts.Should().NotContain(alert => (alert.Code == GateRefused && TellsOfKeys(alert.Detail)) || alert.Code == "instance_leftovers_grew", fleet.Diagnostics());
    }

    [Fact]
    public async Task U_a_percent_cap_alone_tolerates_an_unclaimed_key_and_the_close_never_fails_on_it_once_the_data_has_drained()
    {
        var settings = new Dictionary<string, string>(StringComparer.Ordinal) { ["InstanceMove:Leftovers:MaxUnclaimedPercent"] = "50" };
        await using var fleet = await StartAsync(settings, Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, orphan)).Should().ContainKey(orphan, "the close left the tolerated key where it was");
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty();
        fleet.Alerts.Should().Contain(alert => alert.Code == "instance_leftovers_tolerated", fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => (alert.Code == GateRefused && TellsOfKeys(alert.Detail)) || alert.Code == "instance_leftovers_grew", fleet.Diagnostics());
    }

    // The leader of a fresh start compares the caps every fresh node advertises with its own, whichever node leads.
    [Theory]
    [InlineData("2", "ik1/ip0/uk0/up0/rx1*1|ik2/ip0/uk0/up0/rx1*1")]
    [InlineData("0", "ik1/ip0/uk0/up0/rx1*1|none*1")]
    public async Task F_a_start_is_refused_while_a_node_advertises_other_leftover_caps_or_none_and_leaves_the_source_alone(string otherNodeKeys, string values)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(
            fixture,
            new InstanceMoveFleet.FleetOptions
            {
                RouterSettings = LeftoverSettings(1),
                NodeRouterSettings = node => node == "n1" ? new Dictionary<string, string> { ["InstanceMove:Leftovers:MaxInPlaceKeys"] = otherNodeKeys } : null,
                SharedPrefix = true,
                Caches = [new InstanceMoveFleet.FleetCache(new RouterCacheRegistration<Item> { Name = Name(Suffix), Group = Group, WithoutSource = true, RedisKey = key => key + ":" + Suffix }, library => Move(library, Suffix))],
            });
        await WriteAsync(fleet, Suffix, 1, 2, 3);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("leftover_caps_differ", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("instance.fleet:leftover_caps_differ:", StringComparison.Ordinal) && alert.Detail.Contains(values, StringComparison.Ordinal), fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => alert.Detail.Contains("urn:ime-", StringComparison.Ordinal), "no node name is in the reason");
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().HaveCount(3);
    }

    // An unclaimed key has no cache that explains it, so the close reads it with the leader's own caps: with none it is an invalid key, as before the kind existed.
    [Fact]
    public async Task U_an_unclaimed_key_written_after_the_start_blocks_the_close_when_no_unclaimed_cap_tolerates_it()
    {
        await using var fleet = await StartAsync(Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        await MoveToCopiedAsync(fleet);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);

        await fleet.SetFlagAsync(Done);
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("unclassified_source_residue", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("unclassified_source_residue", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().NotBe(KeyMoveStates.Done);
        (await RawAsync(TwoServerFixture.Src!, orphan)).Should().ContainKey(orphan, "the source is not retired over a key nobody approved");
    }

    [Fact]
    public async Task U_an_unclaimed_key_written_after_the_start_closes_when_an_unclaimed_cap_tolerates_it()
    {
        await using var fleet = await StartAsync(UnclaimedSettings(1), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        await MoveToCopiedAsync(fleet);
        var orphan = Orphan(fleet, 42);
        await WriteUnclaimedAsync(TimeSpan.FromHours(1), orphan);

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, orphan)).Should().ContainKey(orphan);
        fleet.Alerts.Should().NotContain(alert => alert.Code == "instance_leftovers_grew", "one key is within a cap of one");
    }

    [Fact]
    public async Task A_move_reaches_done_past_accepted_foreign_keys_and_leaves_them_as_they_were()
    {
        var settings = new Dictionary<string, string>(StringComparer.Ordinal) { ["InstanceMove:Leftovers:AcceptForeignKeys"] = "true" };
        await using var fleet = await StartAsync(settings, Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var version = $"{fleet.SourcePrefix}2.0.0_Prices::537";
        var ack = fleet.SourcePrefix + RedisCutoverStore.RecordNames("ime" + fleet.LibraryPrefix[3..^1], "gone").Last();
        await WriteOldKeysAsync(TimeSpan.FromHours(1), version);
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await src.GetDatabase().HashSetAsync(ack, "node", "1:1");
        await src.GetDatabase().KeyExpireAsync(ack, TimeSpan.FromHours(1));

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await src.GetDatabase().StringGetAsync(version)).Should().Be((RedisValue)"old");
        (await src.GetDatabase().HashGetAllAsync(ack)).Should().Equal(new HashEntry("node", "1:1"));
        (await RawAsync(TwoServerFixture.Dst!, version)).Should().BeEmpty();
        (await RawAsync(TwoServerFixture.Dst!, ack)).Should().BeEmpty();
        fleet.Alerts.Should().Contain(alert => alert.Code == "instance_leftovers_tolerated" && alert.Detail.Contains("foreign=1/*,", StringComparison.Ordinal), fleet.Diagnostics());
    }

    private static async Task MoveToCopiedAsync(InstanceMoveFleet fleet)
    {
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }
    }
    // A refusal while the nodes still agree on their view is no news; one that names the keys of the source is.
    private static bool TellsOfKeys(string detail) => detail.Contains("in_place", StringComparison.Ordinal) || detail.Contains("unclaimed", StringComparison.Ordinal) || detail.Contains("invalid=", StringComparison.Ordinal) || detail.Contains("foreign_source_keys=", StringComparison.Ordinal);

    // A key under the data affix that no cache of the move claims and no scan of it matches.
    private static string Orphan(InstanceMoveFleet fleet, int n) => $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orphan:{n}";

    private static Dictionary<string, string> UnclaimedSettings(int keys, bool logKeyNames = false) => new(StringComparer.Ordinal)
    {
        ["InstanceMove:Leftovers:MaxUnclaimedKeys"] = keys.ToString(System.Globalization.CultureInfo.InvariantCulture),
        ["InstanceMove:Leftovers:LogKeyNames"] = logKeyNames ? "true" : "false",
    };

    private static async Task WriteUnclaimedAsync(TimeSpan? expiry, params string[] keys)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        foreach (var key in keys)
        {
            await src.GetDatabase().StringSetAsync(key, "orphan", expiry is { } lifetime ? new Expiration(lifetime) : Expiration.Default);
        }
    }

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
