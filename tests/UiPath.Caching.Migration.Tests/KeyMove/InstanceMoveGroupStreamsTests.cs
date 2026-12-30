using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>An instance move of several groups whose caches each have a stream topic of their own, one group after the other between two servers.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveGroupStreamsTests(TwoServerFixture fixture)
{
    private const int Nodes = 3;
    private const string First = InstanceMoveFleet.Group;
    private const string Second = InstanceMoveFleet.SecondGroup;
    private const string Third = InstanceMoveFleet.ThirdGroup;
    private const string Queue = "queue";
    private const string OtherQueue = "other-queue";
    private const string Orphan = "urn:orphan";

    // Longer than the clock moves in a test, so only an event takes a local copy away.
    private static readonly TimeSpan LocalCap = TimeSpan.FromDays(30);

    private static readonly string[] AllGroups = [First, Second, Third];

    private int _writes;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Groups_with_stream_topics_go_one_after_the_other_and_every_write_reaches_every_node()
    {
        await using var fleet = await StartAsync(AllGroups);
        await WriteEverywhereAsync(fleet, AllGroups);

        await InstanceMoveGroupsTests.MoveAsync(fleet, First, KeyMoveStates.Copied);
        await WriteEverywhereAsync(fleet, AllGroups);
        var waiting = await StreamsAsync(fleet, RecordSide.Src, Second, Third);
        await CloseAsync(fleet, First);

        (await StreamsAsync(fleet, RecordSide.Src, Second, Third)).Should().Equal(waiting, "the close of the first group retires its own streams only");

        await InstanceMoveGroupsTests.MoveAsync(fleet, Second, KeyMoveStates.Copying);
        await ShouldAnnounceWhereTheStageSaysAsync(fleet, done: First, moving: Second, off: Third);
        await InstanceMoveGroupsTests.MoveAsync(fleet, Second, KeyMoveStates.Copied, from: KeyMoveStates.Copying);
        await ShouldAnnounceWhereTheStageSaysAsync(fleet, done: First, moving: Second, off: Third);
        var finished = await StreamsAsync(fleet, RecordSide.Dst, First);
        await CloseAsync(fleet, Second);

        (await StreamsAsync(fleet, RecordSide.Dst, First)).Should().Equal(finished, "the close of the second group leaves the streams of the first one");
        await WriteEverywhereAsync(fleet, AllGroups);

        await InstanceMoveGroupsTests.MoveAsync(fleet, Third, KeyMoveStates.Copied);
        await CloseAsync(fleet, Third);
        await WriteEverywhereAsync(fleet, AllGroups);
    }

    [Fact]
    public async Task The_way_back_of_the_second_group_leaves_the_streams_sets_and_keys_of_the_finished_one()
    {
        string[] groups = [First, Second];
        await using var fleet = await StartAsync(groups, (Queue, First), (OtherQueue, Second));
        await WriteEverywhereAsync(fleet, groups);
        await InstanceMoveGroupsTests.MoveAsync(fleet, First, KeyMoveStates.Copied);
        await CloseAsync(fleet, First);
        await InstanceMoveGroupsTests.MoveAsync(fleet, Second, KeyMoveStates.Copied);
        await WriteEverywhereAsync(fleet, groups);

        // A drain of this stream would wait for the group, then destroy it.
        await fleet.AddConsumerGroupAsync(RecordSide.Dst, First, Orphan);
        var streams = await StreamsAsync(fleet, RecordSide.Dst, First);
        var data = await DataAsync(fleet, First);
        (await fleet.Set(0, Queue).AddAsync("q", new Item("kept"), null, Ct)).Should().BeTrue(fleet.Diagnostics());

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 90);

        (await StreamsAsync(fleet, RecordSide.Dst, First)).Should().Equal(streams).And.OnlyContain(stream => stream.Value.Contains(Orphan, StringComparison.Ordinal));
        (await DataAsync(fleet, First)).Should().Equal(data).And.NotBeEmpty();
        (await fleet.Set(1, Queue).MembersAsync<Item>("q", null, Ct)).Should().Equal(new Item("kept"));
        (await DataAsync(fleet, Second)).Should().BeEmpty("the way back leaves no key of the second group on the destination");
        (await fleet.Set(0, OtherQueue).AddAsync("q", new Item("back"), null, Ct)).Should().BeTrue(fleet.Diagnostics());
        (await fleet.Set(1, OtherQueue).PopAsync<Item>("q", null, Ct)).Should().Be(new Item("back"));
        await ShouldHoldNoEntryAsync(fleet, RecordSide.Src, First);
        await WriteEverywhereAsync(fleet, groups);
    }

    private static IEnumerable<string> CachesOf(string group) => [group + "-items", group + "-orders"];

    private static async Task CloseAsync(InstanceMoveFleet fleet, string group)
    {
        await InstanceMoveGroupsTests.MoveAsync(fleet, group, KeyMoveStates.Done, from: KeyMoveStates.Copied);
        await InstanceMoveGroupsTests.FinishAsync(fleet);
    }

    private static async Task<Dictionary<string, string>> StreamsAsync(InstanceMoveFleet fleet, RecordSide side, params string[] groups)
    {
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var group in groups)
        {
            foreach (var (stream, text) in await fleet.StreamsAsync(side, group))
            {
                found.Add(stream, text);
            }
        }

        found.Should().HaveCount(groups.Length * 2, "each cache has a stream of its own");
        return found;
    }

    private static async Task<Dictionary<string, string>> DataAsync(InstanceMoveFleet fleet, string group)
    {
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var cache in CachesOf(group))
        {
            foreach (var (key, value) in await fleet.DataAsync(RecordSide.Dst, cache))
            {
                found.Add(key, value);
            }
        }

        return found;
    }

    private static async Task<Dictionary<string, string>> LastEntriesAsync(InstanceMoveFleet fleet, RecordSide side, string group) =>
        (await StreamsAsync(fleet, side, group)).ToDictionary(stream => stream.Key, stream => stream.Value.Split(' ')[0]);

    // The stream was retired; a node that still subscribes to it makes it again, and an entry would raise its last identity for good.
    private static async Task ShouldHoldNoEntryAsync(InstanceMoveFleet fleet, RecordSide side, string group) =>
        (await LastEntriesAsync(fleet, side, group)).Values.Should().OnlyContain(last => last.Length == 0 || last == "0-0");

    private async Task ShouldAnnounceWhereTheStageSaysAsync(InstanceMoveFleet fleet, string done, string moving, string off)
    {
        var offAtDestination = await LastEntriesAsync(fleet, RecordSide.Dst, off);
        var before = await StreamsAsync(fleet, RecordSide.Dst, moving, done);
        var source = await StreamsAsync(fleet, RecordSide.Src, moving, off);

        await WriteEverywhereAsync(fleet, AllGroups);

        await ShouldHoldNoEntryAsync(fleet, RecordSide.Src, done);
        (await LastEntriesAsync(fleet, RecordSide.Dst, off)).Should().Equal(offAtDestination, "a group that has not started announces nothing on the destination");
        (await StreamsAsync(fleet, RecordSide.Dst, moving, done)).Should().OnlyContain(stream => stream.Value != before[stream.Key]);
        (await StreamsAsync(fleet, RecordSide.Src, moving, off)).Should().OnlyContain(stream => stream.Value != source[stream.Key]);
    }

    // Every node holds a local copy of each key, then one node writes it: each other node must drop its copy.
    private async Task WriteEverywhereAsync(InstanceMoveFleet fleet, IEnumerable<string> groups)
    {
        foreach (var cache in groups.SelectMany(CachesOf))
        {
            var key = cache + ":k";
            var writer = _writes % Nodes;
            var value = $"v{_writes++}";
            for (var node = 0; node < Nodes; node++)
            {
                await fleet.Cache(node, cache).GetAsync(key, Ct);
            }

            (await fleet.Cache(writer, cache).SetAsync(key, new Item(value), token: Ct)).Should().BeTrue(fleet.Diagnostics());
            for (var node = 0; node < Nodes; node++)
            {
                var reader = fleet.Cache(node, cache);
                await InstanceMoveFleet.UntilAsync(
                    async () =>
                    {
                        await Task.Yield();
                        return (await reader.GetAsync(key, Ct))?.Name == value;
                    },
                    $"node {node} reads {value} of {key}: {fleet.Diagnostics()}");
            }
        }
    }

    private Task<InstanceMoveFleet> StartAsync(string[] groups, params (string Name, string Group)[] sets) =>
        InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
        {
            Nodes = Nodes,
            Groups = groups,
            SetCaches = sets,
            Caches = [.. groups.SelectMany(CachesOf, (group, cache) => InstanceMoveFleet.StringCache(cache, localCap: LocalCap, group: group))],
        });
}
