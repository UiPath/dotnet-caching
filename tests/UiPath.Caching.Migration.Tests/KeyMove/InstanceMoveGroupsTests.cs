using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>An instance move whose two groups go one after the other between two servers.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveGroupsTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Done = 5;
    private const int KeysOfAGroup = 4;
    private const string GateRefused = "instance_gate_refused";
    private const string StartBlocked = "start_blocked";

    private static readonly string[] BothGroups = [InstanceMoveFleet.Group, InstanceMoveFleet.SecondGroup];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_second_group_starts_and_copies_after_the_first_one_is_done_and_swept()
    {
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "v1");

        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Done);
        await FinishAsync(fleet);

        (await fleet.MoveRecordsAsync()).Should().BeEmpty("a finished move leaves no transfer record and no checkpoint");
        await ShouldReadAsync(fleet, "v1");

        await MoveAsync(fleet, InstanceMoveFleet.SecondGroup, KeyMoveStates.Copying);
        await ShouldReadAsync(fleet, "v1");
        await WriteAsync(fleet, "v2");
        await ShouldReadAsync(fleet, "v2");

        await MoveAsync(fleet, InstanceMoveFleet.SecondGroup, KeyMoveStates.Done, from: KeyMoveStates.Copying);
        await FinishAsync(fleet);
        await ShouldReadAsync(fleet, "v2");
    }

    [Fact]
    public async Task With_every_flag_at_done_the_groups_move_one_after_the_other_in_their_registered_order()
    {
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "v1");
        string[] lastFirst = [InstanceMoveFleet.SecondGroup, InstanceMoveFleet.Group];
        foreach (var group in lastFirst)
        {
            fleet.Moving = group;
            await fleet.SetFlagAsync(Done);
        }

        // No call is made between the groups, and the group registered last always steps first.
        var finished = new HashSet<string>();
        for (var i = 0; i < 80 && finished.Count < lastFirst.Length; i++)
        {
            // The loops of the groups run beside each other, so one pause counts for both.
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            foreach (var group in lastFirst.Except(finished))
            {
                fleet.Moving = group;
                if (await StepAloneAsync(fleet))
                {
                    finished.Add(group);
                }

                if (group == InstanceMoveFleet.SecondGroup && !finished.Contains(InstanceMoveFleet.Group))
                {
                    (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off, "the group before it is not finished");
                }
            }
        }

        finished.Should().BeEquivalentTo(lastFirst, fleet.Diagnostics());
        fleet.Alerts.Should().Contain(alert => alert.Group == InstanceMoveFleet.SecondGroup && alert.Detail.Contains($"instance.other_groups:{InstanceMoveFleet.Group}:not_started", StringComparison.Ordinal));
        await ShouldReadAsync(fleet, "v1");
    }

    [Fact]
    public async Task Three_groups_with_every_flag_at_done_read_right_at_every_stage()
    {
        string[] groups = [InstanceMoveFleet.Group, InstanceMoveFleet.SecondGroup, InstanceMoveFleet.ThirdGroup];
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
        {
            Groups = groups,
            Caches = [.. groups.Select(group => InstanceMoveFleet.StringCache("cache-" + group, group: group))],
        });
        await WriteEachAsync("v0");
        foreach (var group in groups)
        {
            fleet.Moving = group;
            await fleet.SetFlagAsync(Done);
        }

        var finished = new List<string>();
        for (var i = 0; i < 120 && finished.Count < groups.Length; i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            foreach (var group in groups.Except(finished).ToArray())
            {
                fleet.Moving = group;
                if (await StepAloneAsync(fleet))
                {
                    finished.Add(group);
                    await WriteEachAsync("v" + finished.Count);
                }

                await ReadEachAsync("v" + finished.Count);
            }
        }

        finished.Should().Equal(groups, fleet.Diagnostics());
        (await fleet.SourceDataKeysAsync()).Should().BeEmpty();

        async Task WriteEachAsync(string value)
        {
            foreach (var cache in groups.Select(group => "cache-" + group))
            {
                (await fleet.Cache(0, cache).SetAsync(cache + ":k", new Item(value), token: Ct)).Should().BeTrue(fleet.Diagnostics());
            }
        }

        async Task ReadEachAsync(string value)
        {
            foreach (var (cache, node) in groups.SelectMany(_ => Enumerable.Range(0, 2), (group, node) => ("cache-" + group, node)))
            {
                ((await fleet.Cache(node, cache).GetAsync(cache + ":k", Ct))?.Name).Should().Be(value, $"node {node} reads {cache}: {fleet.Diagnostics()}");
            }
        }
    }

    [Fact]
    public async Task The_second_group_does_not_start_until_the_sweep_of_the_first_one_is_stored()
    {
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "v1");
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Done);
        var open = await fleet.ClaimsAsync();
        await fleet.StepUntilSweptAsync();

        // What a leader leaves that stops after the last delete of the sweep and before it stores the marker.
        await fleet.ReleaseLeaseAsync();
        await fleet.RestoreStateAsync([.. (await fleet.CopyStateAsync()).Where(entry => entry.Name != StateFields.Swept)]);
        await fleet.PutClaimsAsync(open[0], open[1]);

        fleet.Moving = InstanceMoveFleet.SecondGroup;
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => RefusedForTheOther(fleet));

        RefusedForTheOther(fleet).Should().BeTrue(fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        await ShouldReadAsync(fleet, "v1");

        fleet.Moving = InstanceMoveFleet.Group;
        (await fleet.StateAsync()).MoveFinished.Should().BeFalse("the sweep is still to be stored");
        await FinishAsync(fleet);

        await MoveAsync(fleet, InstanceMoveFleet.SecondGroup, KeyMoveStates.Copying);
        await ShouldReadAsync(fleet, "v1");
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied)]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(KeyMoveStates.Copying)]
    public async Task A_failover_of_the_destination_while_the_second_group_copies_gives_no_old_value_of_the_move(string saved)
    {
        // The stage is the one the destination falls back to: the first group's Copied, its Done before the sweep, or the second group's Copying.
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "v1");
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Copied);
        await SaveAtAsync(KeyMoveStates.Copied);
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Done, from: KeyMoveStates.Copied);
        await SaveAtAsync(KeyMoveStates.Done);
        await FinishAsync(fleet);
        await MoveAsync(fleet, InstanceMoveFleet.SecondGroup, KeyMoveStates.Copying);
        await SaveAtAsync(KeyMoveStates.Copying);
        await WriteAsync(fleet, "last");
        await fleet.StepAsync();

        await InstanceMoveFleet.LoseUnsavedWritesAsync(TwoServerFixture.Dst!);
        await fleet.ReconnectAsync();

        // The first group lives on the destination alone, which gives back what it saved, as any server does. The second group still has its source, so an older value of it would come from the move.
        var allowed = KeysOf(InstanceMoveFleet.Group).ToDictionary(key => key, _ => new string?[] { "saved", "last", null });
        foreach (var key in KeysOf(InstanceMoveFleet.SecondGroup))
        {
            allowed[key] = ["last", null];
        }

        await StepAndReadAsync(fleet, allowed);
        foreach (var group in BothGroups)
        {
            var key = KeysOf(group).First();
            var write = fleet.Cache(0, CacheOf(group)).SetAsync(key, new Item("new"), token: Ct).AsTask();
            await fleet.WithRunningClockAsync(write);
            allowed[key] = await write ? ["new", null] : allowed[key];
        }

        await StepAndReadAsync(fleet, allowed);
        foreach (var group in BothGroups)
        {
            fleet.Moving = group;
            await fleet.ReleaseLeaseAsync();
        }

        await fleet.RestartAllAsync();
        await StepAndReadAsync(fleet, allowed);

        async Task SaveAtAsync(string stage)
        {
            if (stage == saved)
            {
                await WriteAsync(fleet, "saved");
                await InstanceMoveFleet.SaveAsync(TwoServerFixture.Dst!);
            }
        }
    }

    [Fact]
    public async Task A_group_that_falls_back_to_before_its_sweep_is_swept_again()
    {
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "v1");
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Done);
        await InstanceMoveFleet.SaveAsync(TwoServerFixture.Dst!);
        await FinishAsync(fleet);

        // The leader confirms the stored sweep and clears what a finished move no longer needs.
        await fleet.StepUntilAsync(_ => false);
        await InstanceMoveFleet.LoseUnsavedWritesAsync(TwoServerFixture.Dst!);
        await fleet.ReconnectAsync();
        (await fleet.StateAsync()).MoveFinished.Should().BeFalse();

        await fleet.StepUntilSweptAsync();
    }

    [Theory]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(KeyMoveStates.Copied)]
    [InlineData(null)]
    public async Task A_finished_group_that_falls_back_while_the_second_one_copies_takes_nothing_from_the_source(string? stage)
    {
        // The record of the first group falls back to its Done before the sweep, to its Copied, or is gone, and its first values stand on the source again.
        await using var fleet = await StartAsync();
        await WriteAsync(fleet, "first");
        var firstValues = await CopySourceAsync(fleet);
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Copied);
        var copied = await fleet.CopyStateAsync();
        await MoveAsync(fleet, InstanceMoveFleet.Group, KeyMoveStates.Done, from: KeyMoveStates.Copied);
        var unswept = await fleet.CopyStateAsync();
        await FinishAsync(fleet);
        await MoveAsync(fleet, InstanceMoveFleet.SecondGroup, KeyMoveStates.Copying);
        await WriteAsync(fleet, "last");
        await PutOnSourceAsync(firstValues);

        fleet.Moving = InstanceMoveFleet.Group;
        await (stage switch
        {
            KeyMoveStates.Done => fleet.RestoreStateAsync(unswept),
            KeyMoveStates.Copied => fleet.RestoreStateAsync(copied),
            _ => fleet.DropStateAsync(),
        });
        await fleet.ApplyAsync();

        var unanswered = stage == KeyMoveStates.Copied;
        await ShouldReadAsync(fleet, InstanceMoveFleet.Group, unanswered ? null : "last");
        await ShouldReadAsync(fleet, InstanceMoveFleet.SecondGroup, "last");
        await TryToFinishTheSecondAsync(fleet);
        RefusedForTheOther(fleet).Should().Be(stage is not null, fleet.Diagnostics());

        var written = KeysOf(InstanceMoveFleet.Group).First();
        var write = fleet.Cache(0, CacheOf(InstanceMoveFleet.Group)).SetAsync(written, new Item("last"), token: Ct).AsTask();
        await fleet.WithRunningClockAsync(write);
        (await write).Should().Be(!unanswered, fleet.Diagnostics());
        (await fleet.SourceDataKeysAsync()).Should().HaveCount(stage == KeyMoveStates.Done ? KeysOfAGroup - 1 : KeysOfAGroup, "a write deletes the source copy first until the sweep is stored, and a node that saw it stored writes the destination alone");

        if (stage == KeyMoveStates.Done)
        {
            fleet.Moving = InstanceMoveFleet.Group;
            await fleet.StepUntilSweptAsync();
            (await fleet.SourceDataKeysAsync()).Should().BeEmpty();
        }

        await fleet.RestartAllAsync();
        await fleet.ApplyAsync();
        await ShouldReadAsync(fleet, InstanceMoveFleet.Group, stage == KeyMoveStates.Done ? "last" : null);
        await ShouldReadAsync(fleet, InstanceMoveFleet.SecondGroup, "last");
    }

    // Takes the group from Off, or from the stage it is at, to a later one.
    internal static async Task MoveAsync(InstanceMoveFleet fleet, string group, string to, string from = KeyMoveStates.Off)
    {
        fleet.Moving = group;
        if (from == KeyMoveStates.Off)
        {
            await fleet.SetFlagAsync(Copying);
            await fleet.StampDryRunAsync();
        }

        var steps = Forward.Append((Stage: KeyMoveStates.Done, Flag: Done)).ToList();
        foreach (var (stage, flag) in steps.Skip(steps.FindIndex(step => step.Stage == from) + 1))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            if (stage == to)
            {
                return;
            }
        }
    }

    // The sweep of the moving group is stored and its claim closed.
    internal static async Task FinishAsync(InstanceMoveFleet fleet)
    {
        await fleet.StepUntilSweptAsync();
        for (var i = 0; i < 10 && !await ClosedAsync(fleet); i++)
        {
            await fleet.StepUntilAsync(_ => true);
            await fleet.StepUpkeepAsync();
        }

        (await ClosedAsync(fleet)).Should().BeTrue(fleet.Diagnostics());
    }

    private static bool RefusedForTheOther(InstanceMoveFleet fleet) =>
        fleet.Alerts.Any(alert => alert.Group == InstanceMoveFleet.SecondGroup && alert.Code is StartBlocked or GateRefused && alert.Detail.Contains("instance.other_groups", StringComparison.Ordinal));

    // Reads every key on both nodes before the first step and after each one.
    private static async Task StepAndReadAsync(InstanceMoveFleet fleet, Dictionary<string, string?[]> allowed)
    {
        for (var round = 0; round < 5; round++)
        {
            foreach (var (group, key) in BothGroups.SelectMany(KeysOf, (group, key) => (group, key)))
            {
                for (var node = 0; node < 2; node++)
                {
                    var read = (await fleet.Cache(node, CacheOf(group)).GetAsync(key, Ct))?.Name;
                    allowed[key].Should().Contain(read, $"node {node} reads {key} in round {round}: {fleet.Diagnostics()}");
                }
            }

            foreach (var group in BothGroups)
            {
                fleet.Moving = group;
                await fleet.StepUntilAsync(_ => true);
            }
        }
    }

    private static Task<InstanceMoveFleet> StartAsync(TwoServerFixture fixture) =>
        InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { TwoGroups = true, WithoutBroadcast = true });

    private static string CacheOf(string group) => group == InstanceMoveFleet.Group ? InstanceMoveFleet.CacheName : InstanceMoveFleet.SecondCacheName;

    private static IEnumerable<string> KeysOf(string group) => Enumerable.Range(0, KeysOfAGroup).Select(i => $"{CacheOf(group)}:k{i}");

    // One round of the loops a leader runs for a group: the driver, the mover and the upkeep. True once the group is swept and its claim closed.
    private static async Task<bool> StepAloneAsync(InstanceMoveFleet fleet)
    {
        var state = await fleet.StateAsync();
        if (state is { Durable: true, State: KeyMoveStates.Off })
        {
            await fleet.StampDryRunAsync();
        }

        if (state is { Durable: true, State: KeyMoveStates.Copying } && state.AllAck == state.Id)
        {
            await fleet.StepMoverAsync(InstanceMoverStepKind.Drained);
        }

        await fleet.StepAsync();
        if (state is { Durable: true, State: KeyMoveStates.Done })
        {
            await fleet.StepUntilSweptAsync();
            await fleet.StepUpkeepAsync();
        }

        return (await fleet.StateAsync()).MoveFinished && await ClosedAsync(fleet);
    }

    private static async Task<bool> ClosedAsync(InstanceMoveFleet fleet) =>
        (await fleet.ClaimsAsync()).All(claim => claim.StartsWith(ClaimGrammar.Closed + "|", StringComparison.Ordinal));

    private static async Task WriteAsync(InstanceMoveFleet fleet, string value)
    {
        foreach (var (group, node) in new[] { (InstanceMoveFleet.Group, 0), (InstanceMoveFleet.SecondGroup, 1) })
        {
            foreach (var key in KeysOf(group))
            {
                (await fleet.Cache(node, CacheOf(group)).SetAsync(key, new Item(value), token: Ct)).Should().BeTrue(fleet.Diagnostics());
            }
        }
    }

    private static async Task ShouldReadAsync(InstanceMoveFleet fleet, string value)
    {
        foreach (var group in BothGroups)
        {
            await ShouldReadAsync(fleet, group, value);
        }
    }

    private static async Task ShouldReadAsync(InstanceMoveFleet fleet, string group, string? value)
    {
        foreach (var key in KeysOf(group))
        {
            for (var node = 0; node < 2; node++)
            {
                ((await fleet.Cache(node, CacheOf(group)).GetAsync(key, Ct))?.Name).Should().Be(value, $"node {node} reads {key}: {fleet.Diagnostics()}");
            }
        }
    }

    // Steps the second group towards its next stages until a gate refuses it for the first one.
    private static async Task TryToFinishTheSecondAsync(InstanceMoveFleet fleet)
    {
        fleet.Moving = InstanceMoveFleet.SecondGroup;
        await fleet.DrainAsync();
        await fleet.SetFlagAsync(Done);
        await fleet.StepUntilAsync(_ => RefusedForTheOther(fleet));
    }

    private static async Task<Dictionary<string, byte[]>> CopySourceAsync(InstanceMoveFleet fleet)
    {
        await using var source = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var copies = new Dictionary<string, byte[]>();
        foreach (var key in await fleet.SourceDataKeysAsync())
        {
            copies[key] = (await source.GetDatabase().KeyDumpAsync(key))!;
        }

        copies.Should().HaveCount(KeysOfAGroup);
        return copies;
    }

    private static async Task PutOnSourceAsync(Dictionary<string, byte[]> copies)
    {
        await using var source = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        foreach (var (key, copy) in copies)
        {
            await source.GetDatabase().KeyRestoreAsync(key, copy);
        }
    }

    private Task<InstanceMoveFleet> StartAsync() => StartAsync(fixture);
}
