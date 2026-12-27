using System.Reflection;

namespace UiPath.Caching.Tests;

public class RecentFillsTests
{
    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly List<string> _undone = [];
    private readonly List<string> _results = [];
    private readonly List<Func<CancellationToken, Task>> _started = [];
    private readonly RecentFills _fills;
    private Func<RecentFills.Due, Task<string>>? _undo;

    public RecentFillsTests() => _fills = new RecentFills(_clock, _started.Add, UndoAsync, _results.Add);

    [Theory]
    [InlineData(false, (int)PeerChangeKinds.Removal, true)]
    [InlineData(false, (int)PeerChangeKinds.Write, false)]
    [InlineData(false, (int)PeerChangeKinds.Undo, false)]
    [InlineData(false, (int)(PeerChangeKinds.Write | PeerChangeKinds.Undo), true)]
    [InlineData(true, (int)PeerChangeKinds.Write, true)]
    [InlineData(true, (int)PeerChangeKinds.Undo, false)]
    public async Task What_is_heard_decides_whether_a_fill_is_taken_back(bool overwrites, int heard, bool takenBack)
    {
        _fills.Add("k", won: true, overwrites: overwrites);

        _fills.Hear("k", (PeerChangeKinds)heard);

        await RunAsync();
        _undone.Should().Equal(takenBack ? ["k"] : []);
    }

    [Theory]
    [InlineData((int)PeerChangeKinds.Write, (int)PeerChangeKinds.Undo)]
    [InlineData((int)PeerChangeKinds.Undo, (int)PeerChangeKinds.Write)]
    public async Task A_write_and_an_undo_take_a_fill_back_in_either_order(int first, int second)
    {
        _fills.Add("k", won: true);
        _fills.Hear("k", (PeerChangeKinds)first);
        _started.Should().BeEmpty();

        _fills.HearAll((PeerChangeKinds)second);

        await RunAsync();
        _undone.Should().Equal("k");
    }

    [Fact]
    public void A_newer_store_forgets_what_was_heard_before_it_and_one_of_unknown_outcome_does_not()
    {
        _fills.Add("k", won: true);
        _fills.Hear("k", PeerChangeKinds.Write);
        _fills.Add("k", won: true);
        _fills.Hear("k", PeerChangeKinds.Undo);
        _started.Should().BeEmpty();

        _fills.Add("k", won: false);
        _fills.Hear("k", PeerChangeKinds.Write);

        _started.Should().ContainSingle("the undo was heard of the store that may still be there");
    }

    [Fact]
    public void Nothing_is_allocated_before_the_first_fill()
    {
        _fills.Hear("k", PeerChangeKinds.Removal);
        _fills.HearAll(PeerChangeKinds.Removal);
        _fills.Mark("k").Should().Be(0);
        _fills.Drop("k", 1);

        _fills.Any.Should().BeFalse();
        foreach (var name in new[] { "_index", "_due", "_waiting" })
        {
            typeof(RecentFills).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_fills).Should().BeNull(name);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_write_ends_only_the_stores_remembered_when_it_was_sent(bool heard)
    {
        _fills.Add("k", won: true);
        if (heard)
        {
            _fills.Hear("k", PeerChangeKinds.Removal);
        }

        var sent = _fills.Mark("k");
        _fills.Add("k", won: false);
        _fills.Hear("k", PeerChangeKinds.Removal);

        _fills.Drop("k", sent);

        _fills.Waiting.Should().Be(1, "the later store may have landed after the write");
        _fills.Drop("k", _fills.Mark("k"));
        _fills.Any.Should().BeFalse();
    }

    [Fact]
    public void A_store_remembered_while_a_write_was_on_its_way_stays_for_a_later_removal()
    {
        _fills.Add("k", won: true);
        var sent = _fills.Mark("k");
        _fills.Add("k", won: true);

        _fills.Drop("k", sent);
        _fills.Hear("k", PeerChangeKinds.Removal);

        _fills.Waiting.Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_store_with_no_check_that_ended_while_this_node_wrote_gives_way_to_the_write(bool overwrites)
    {
        var sent = _fills.Mark("k");
        _fills.Add("k", won: false, overwrites: overwrites);
        _fills.Drop("k", sent);

        _fills.HearOwn("k", sent);

        _fills.Waiting.Should().Be(overwrites ? 1 : 0);
        _fills.Count.Should().Be(overwrites ? 0 : 1);
    }

    [Fact]
    public void A_clear_by_prefix_is_heard_by_the_keys_under_it()
    {
        _fills.Add("users:1", won: true);
        _fills.Add("Users:1", won: true);
        _fills.Add("roles:1", won: true);

        _fills.HearAll(PeerChangeKinds.Removal, prefix: "users:");

        _fills.Waiting.Should().Be(1);
        _fills.Count.Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void One_key_that_is_stored_and_removed_again_and_again_holds_one_place(bool stores)
    {
        const int Times = 100;
        for (var i = 0; i < Times; i++)
        {
            _fills.Add("k", won: true);
            _fills.Hear("k", PeerChangeKinds.Removal);
            if (!stores)
            {
                _fills.Drop("k", _fills.Mark("k"));
            }
        }

        _fills.Queued.Should().BeLessThanOrEqualTo(1);
        _results.Should().HaveCount(stores ? Times - 1 : Times).And.AllBe(RecentFills.Superseded);
    }

    [Fact]
    public void A_fill_older_than_its_lifetime_is_forgotten()
    {
        _fills.Add("k", won: true);
        _clock.Advance(RecentFills.Lifetime - TimeSpan.FromTicks(1));
        _fills.Add("m", won: true);
        _clock.Advance(TimeSpan.FromTicks(1));

        _fills.Hear("k", PeerChangeKinds.Removal);
        _started.Should().BeEmpty();
        _fills.Hear("m", PeerChangeKinds.Removal);
        _started.Should().ContainSingle();
    }

    [Fact]
    public void The_next_fill_clears_the_ones_past_their_lifetime()
    {
        _fills.Add("a", won: true);
        _fills.Add("b", won: true);
        _clock.Advance(RecentFills.Lifetime);

        _fills.Add("c", won: true);

        _fills.Count.Should().Be(1);
    }

    [Fact]
    public async Task The_oldest_fill_gives_way_once_the_record_is_full()
    {
        for (var i = 0; i <= RecentFills.Capacity; i++)
        {
            _fills.Add($"k{i}", won: true);
        }

        _fills.Count.Should().Be(RecentFills.Capacity);
        _fills.Hear("k0", PeerChangeKinds.Removal);
        _started.Should().BeEmpty();
        _fills.Hear("k1", PeerChangeKinds.Removal);
        await RunAsync();
        _undone.Should().Equal("k1");
    }

    [Fact]
    public async Task A_removal_of_everything_runs_a_few_undos_at_a_time()
    {
        for (var i = 0; i < 100; i++)
        {
            _fills.Add($"k{i}", won: true);
        }

        _fills.HearAll(PeerChangeKinds.Removal);

        _started.Should().HaveCount(RecentFills.MaxRunning);
        await RunAsync();
        _undone.Should().HaveCount(100).And.OnlyHaveUniqueItems();
        _fills.Any.Should().BeFalse();
        _fills.Undoing.Should().Be(0);
    }

    [Fact]
    public async Task Undos_past_the_bound_are_dropped_and_counted()
    {
        for (var i = 0; i < RecentFills.Capacity; i++)
        {
            _fills.Add($"k{i}", won: true);
        }

        _fills.HearAll(PeerChangeKinds.Removal);
        _fills.Add("late", won: true);
        _fills.Hear("late", PeerChangeKinds.Removal);

        _results.Should().Equal(RecentFills.Dropped);
        await RunAsync();
        _undone.Should().HaveCount(RecentFills.Capacity).And.NotContain("late");
    }

    [Fact]
    public void A_removal_of_everything_reaches_only_its_topic()
    {
        _fills.Add("a", won: true, new TopicKey("one"));
        _fills.Add("b", won: true, new TopicKey("two"));

        _fills.HearAll(PeerChangeKinds.Removal, new TopicKey("one"));

        _fills.Count.Should().Be(1);
        _fills.Waiting.Should().Be(1);
    }

    [Fact]
    public async Task An_undo_that_throws_is_counted_and_the_next_one_runs()
    {
        _undo = due => due.Key == "a" ? throw new InvalidOperationException() : Task.FromResult(RecentFills.Undone);
        _fills.Add("a", won: true);
        _fills.Add("b", won: true);

        _fills.HearAll(PeerChangeKinds.Removal);

        await RunAsync();
        _results.Should().BeEquivalentTo(RecentFills.Failed, RecentFills.Undone);
        _fills.Any.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_of_this_node_before_the_undo_asked_ends_it(bool stores)
    {
        _fills.Add("k", won: true);
        _fills.Hear("k", PeerChangeKinds.Removal);
        if (stores)
        {
            _fills.Add("k", won: true);
        }
        else
        {
            _fills.Drop("k", _fills.Mark("k"));
        }

        await RunAsync();

        _undone.Should().BeEmpty();
        _results.Should().Equal(RecentFills.Superseded);
    }

    private async Task<string> UndoAsync(RecentFills.Due due, CancellationToken token)
    {
        if (!_fills.Take(due))
        {
            return RecentFills.Superseded;
        }

        _undone.Add(due.Key);
        return _undo is { } undo ? await undo(due) : RecentFills.Undone;
    }

    private async Task RunAsync()
    {
        foreach (var work in _started)
        {
            await work(TestContext.Current.CancellationToken);
        }

        _started.Clear();
    }
}
