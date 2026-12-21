using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class StandardInventoryFlightsTests
{
    private const string Group = "g";
    private const string StateId = "s1";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_count_that_ended_unread_more_than_the_reuse_window_ago_is_not_served()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var counts = new Queue<TaskCompletionSource<StandardInspection>>();
        var flights = new StandardInventoryFlights(Data(counts, []), time);
        var first = Count(counts);

        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull("the count runs off the step");
        first.SetResult(new StandardInspection(0, false, false));
        await flights.InFlight(Group);
        time.Advance(InventoryMoverStatus.ReuseFor);
        var second = Count(counts);

        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull("the count ended a reuse window ago, though no step read it");
        second.SetResult(new StandardInspection(3, false, false));
        await flights.InFlight(Group);
        (await flights.ReadAsync(Group, StateId, Ct))!.Owned.Should().Be(3);
    }

    [Fact]
    public async Task A_count_begun_before_a_purge_and_ended_after_it_is_not_accepted_and_is_cancelled()
    {
        var counts = new Queue<TaskCompletionSource<StandardInspection>>();
        var tokens = new List<CancellationToken>();
        var flights = new StandardInventoryFlights(Data(counts, tokens), new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var before = Count(counts);
        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull();

        flights.Purged(Group, StateId);
        tokens.Single().IsCancellationRequested.Should().BeTrue("the purge voids the count in flight");
        before.SetResult(new StandardInspection(0, false, false));
        await flights.InFlight(Group);
        var after = Count(counts);

        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull("the count began before the purge");
        after.SetResult(new StandardInspection(1, true, false));
        await flights.InFlight(Group);
        (await flights.ReadAsync(Group, StateId, Ct)).Should().Be(new StandardCount(1, true, false, AfterPurge: true));
    }

    [Fact]
    public async Task A_count_for_another_state_is_cancelled_when_the_state_changes()
    {
        var counts = new Queue<TaskCompletionSource<StandardInspection>>();
        var tokens = new List<CancellationToken>();
        var flights = new StandardInventoryFlights(Data(counts, tokens), new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        _ = Count(counts);
        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull();

        (await flights.ReadAsync(Group, "s2", Ct)).Should().BeNull();

        tokens.Single().IsCancellationRequested.Should().BeTrue("a count for the old state is no evidence any more");
    }

    [Fact]
    public async Task A_held_count_outlives_its_window_and_starts_none_until_a_purge_or_another_state_drops_it()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var counts = new Queue<TaskCompletionSource<StandardInspection>>();
        var flights = new StandardInventoryFlights(Data(counts, []), time);
        var first = Count(counts);
        (await flights.ReadAsync(Group, StateId, Ct)).Should().BeNull();
        first.SetResult(new StandardInspection(0, false, false));
        await flights.InFlight(Group);
        time.Advance(InventoryMoverStatus.ReuseFor * 2);

        (await flights.ReadAsync(Group, StateId, Ct, hold: true))!.Owned.Should().Be(0, "the round carries the count on");
        flights.Unread(Group).Should().BeFalse("a held count starts none");

        flights.Purged(Group, StateId);
        var afterPurge = Count(counts);
        (await flights.ReadAsync(Group, StateId, Ct, hold: true)).Should().BeNull("a purge drops the held count");
        flights.Unread(Group).Should().BeTrue("a count begun after the purge starts");
        afterPurge.SetResult(new StandardInspection(0, false, false));
        await flights.InFlight(Group);
        _ = Count(counts);

        (await flights.ReadAsync(Group, "s2", Ct, hold: true)).Should().BeNull("a count is held only for the state it began under");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_count_asks_for_TTL_reads_only_when_the_reader_does(bool forTolerance)
    {
        var data = Substitute.For<IGroupDataOps>();
        data.InspectStandardAsync(Group, Arg.Any<CancellationToken>(), Arg.Any<bool>()).Returns(new StandardInspection(1, false, false, 1, ["a"], true));
        var flights = new StandardInventoryFlights(data, new ManualTimeProvider(DateTimeOffset.UnixEpoch));

        var counted = await flights.ReadAsync(Group, StateId, Ct, forTolerance: forTolerance);

        await data.Received(1).InspectStandardAsync(Group, Arg.Any<CancellationToken>(), forTolerance);
        counted.Should().BeEquivalentTo(new StandardCount(1, false, false, false, 1, ["a"], true), "the lower-bound flag travels with the count");
    }

    private static TaskCompletionSource<StandardInspection> Count(Queue<TaskCompletionSource<StandardInspection>> counts)
    {
        var count = new TaskCompletionSource<StandardInspection>(TaskCreationOptions.RunContinuationsAsynchronously);
        counts.Enqueue(count);
        return count;
    }

    private static IGroupDataOps Data(Queue<TaskCompletionSource<StandardInspection>> counts, List<CancellationToken> tokens)
    {
        var data = Substitute.For<IGroupDataOps>();
        data.InspectStandardAsync(Group, Arg.Any<CancellationToken>(), Arg.Any<bool>()).Returns(call =>
        {
            tokens.Add(call.Arg<CancellationToken>());
            return counts.Dequeue().Task;
        });
        return data;
    }
}
